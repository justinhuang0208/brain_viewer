"""Local stdio MCP interface to the Brain Toolbox CLI."""
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Annotated, Literal
from uuid import uuid4

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field

from . import brain_mcp_runs as runs
from .cli_services import _parse_placeholders, simulation_job_summary
from .alpha_registry import get_registry

ROOT = runs.ROOT
FILES = Path(os.environ.get("BRAIN_MCP_WORKSPACE", ROOT / ".brain_cli" / "mcp_files")).expanduser().resolve()
if ROOT.is_relative_to(FILES) or FILES in (ROOT / ".brain_cli",):
    raise ValueError("Use a dedicated MCP workspace separate from credentials and job state.")
server = FastMCP("brain-viewer", instructions=(
    "Discover local fields, operators and templates, then preview and validate before simulation. "
    "Use auth_status to check the shared BRAIN session. Poll operations_status for an operation_id. "
    "Use simulations_inspect or evolution_inspect for a job_id. Relative export paths use the MCP workspace."
))
READ = ToolAnnotations(readOnlyHint=True, openWorldHint=False)
LIVE_READ = ToolAnnotations(readOnlyHint=True, openWorldHint=True)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False)
LIVE_WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=True)
Size = Annotated[int, Field(ge=1, le=100)]
Offset = Annotated[int, Field(ge=0)]
Positive = Annotated[int, Field(ge=1)]
Ratio = Annotated[float, Field(ge=0, le=1)]
Identifier = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]*$")]
Format = Literal["csv", "json"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class SimulationSettings(BaseModel):
    """Overrides for all input expressions. Obtain region-dependent values from simulations_options."""
    model_config = ConfigDict(extra="forbid")
    decay: int | None = None
    delay: int | None = None
    neutralization: str | None = None
    region: str | None = None
    truncation: float | None = None
    universe: str | None = None


class EvolutionSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pop_size: Positive = 40
    generations: Positive = 10
    mutation_rate: Ratio = 0.4
    diversity_weight: Ratio = 0.7
    top_k: Size = 20


def run_cli(*args: str) -> dict[str, object]:
    proc = subprocess.run(runs.cli_command(args), cwd=runs.CODE_ROOT, capture_output=True,
                          text=True, encoding="utf-8", timeout=45)
    return runs.decode_result(proc.stdout, proc.returncode, proc.stderr)


def flags(**options):
    args = []
    for key, value in options.items():
        flag = "--" + key.replace("_", "-")
        if isinstance(value, bool):
            if value:
                args.append(flag)
        elif value is not None:
            args.append(f"{flag}={value}")
    return args


def query_text(value: str) -> str:
    if not value.strip() or value.startswith("-"):
        raise ValueError("Expected nonempty text that does not begin with a dash")
    return value


def page(result, limit, offset, key=None, total=None):
    data = result["data"]
    rows = data[key] if key else data
    total = len(rows) if total is None else total
    end = offset + limit
    if key:
        data[key] = rows[offset:end]
    else:
        result["data"] = rows[offset:end]
    result.update(total=total, next_offset=end if end < total else None)
    return result


def file_path(name, suffixes, *, source=None, output=False):
    """Read from the relevant data folder or workspace. Write exports inside the workspace."""
    path = Path(name)
    if path.suffix.lower() not in suffixes:
        raise ValueError(f"Expected a file ending in {' or '.join(suffixes)}.")
    roots = [FILES]
    if source and not output:
        roots.append((ROOT / source).resolve())
    for root in roots:
        candidate = (root / path).resolve()
        if candidate.is_relative_to(root):
            if output:
                candidate.parent.mkdir(parents=True, exist_ok=True)
                return str(candidate)
            if candidate.is_file():
                return str(candidate)
    raise ValueError(f"Use a file in {', '.join(map(str, roots))}.")


def template_args(template, template_name, pools):
    if bool(template_name) == bool(template):
        raise ValueError("Supply exactly one of template_name and template.")
    if template_name:
        template = templates_show(template_name)["data"]["code"]
    required = set(_parse_placeholders(template))
    if required != pools.keys():
        raise ValueError(f"Supply exactly these pool keys: {sorted(required)}. "
                         'Example: {"field":["volume"]}.')
    args = flags(template=template)
    for name, values in pools.items():
        if not name.isidentifier() or not values or any(not v.strip() or "," in v for v in values):
            raise ValueError("Pools require identifier keys and nonempty, comma-free values.")
        args.extend(flags(pool=f"{name}={','.join(values)}"))
    return args


def simulation_args(code, params, params_file, settings):
    if sum(value is not None for value in (code, params, params_file)) != 1:
        raise ValueError("Supply one of code, params (array of objects), or params_file.")
    if params_file:
        params_file = file_path(params_file, [".py", ".csv", ".json"], source="alphas")
    return flags(code=code, params_json=json.dumps(params) if params is not None else None,
                 params_file=params_file, **(settings.model_dump() if settings else {}))


def compact_job(job):
    if job.get("type") == "simulate":
        return simulation_job_summary(job)
    return {k: v for k, v in job.items() if isinstance(v, (str, int, float, bool)) or v is None}


@server.tool(annotations=LIVE_READ)
def auth_status() -> dict[str, object]:
    """Check saved WQ cookies against BRAIN. A pending Persona challenge includes its URL."""
    return run_cli("auth", "login-status")


@server.tool(annotations=LIVE_WRITE)
def auth_login(action: Literal["start", "complete", "renew"] = "start",
               send_to_telegram: bool = False) -> dict[str, object]:
    """Start or resume Persona, or renew an expired link. Set send_to_telegram to deliver the link.
    After the user verifies, call action=complete. Already valid sessions are reused.
    """
    from . import wq_session as wq
    from .telegram_integration import _send_persona_prompt

    status = auth_status()["data"]
    if status["status"] == "logged_in":
        return status
    session, url = wq.load_pending_persona_session()
    if action == "complete":
        if not url or session is None:
            raise ValueError("No pending verification. Call auth_login with action=start.")
        response = session.post(url, timeout=15)
        if response.ok:
            if not wq.save_login_cookies(session):
                raise ValueError("Session cookies were not saved.")
            return auth_status()["data"]
        return {"status": "persona_pending", "http_status": response.status_code,
                "next_action": "renew" if response.status_code == 410 else "complete",
                "expired_action": "renew",
                "message": "Complete the link and retry. If it expired, use action=renew."}
    if action == "renew" or session is None or not url:
        previous = url
        session, kind, url = wq.authenticate_with_brain(wq.build_session_from_credentials())
        if kind is None:
            return auth_status()["data"]
        if kind != "persona":
            raise ValueError(str(url))
        if action == "renew" and previous == url:
            raise ValueError("BRAIN returned the same inquiry. Retry renewal after it expires.")
    result = {"status": "persona_pending", "persona_url": url, "next_action": "complete"}
    if send_to_telegram:
        try:
            result["telegram_message_id"] = _send_persona_prompt(url)["message_id"]
        except Exception as exc:
            raise ValueError("Telegram delivery failed. Check bot configuration, then retry start.") from exc
    return result


@server.tool(annotations=READ)
def operators_show(name: str, metadata_only: bool = False) -> dict[str, object]:
    """Look up one exact operator from operators_search, e.g. ts_rank, for its signature and documentation."""
    return run_cli("operators", "show", query_text(name), *flags(metadata_only=metadata_only))


@server.tool(annotations=READ)
def operators_search(query: str | None = None, category: str | None = None,
                     limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Browse cached operators or find names by keyword and category. Use next_offset for another page."""
    if query is None:
        result = run_cli("operators", "list")
        if category:
            result["data"] = [op for op in result["data"] if op.get("category", "").lower() == category.lower()]
    else:
        result = run_cli("operators", "search", query_text(query), *flags(category=category))
    return page(result, limit, offset)


@server.tool(annotations=LIVE_WRITE)
def operators_refresh(metadata_only: bool = False) -> dict[str, object]:
    """Replace the local operator catalog from BRAIN. Set metadata_only to skip per-operator docs. Returns operation_id."""
    return runs.start(["operators", "refresh", *flags(metadata_only=metadata_only)])


@server.tool(annotations=READ)
def datasets_list(region: str | None = None, delay: int | None = None, universe: str | None = None,
                  limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """List cached dataset IDs for a scope (default USA, delay 1). Choose an ID for datasets_show."""
    return page(run_cli("datasets", "list", *flags(region=region, delay=delay, universe=universe)), limit, offset)


@server.tool(annotations=READ)
def datasets_scopes() -> dict[str, object]:
    """Discover cached SQLite region, delay and universe coverage before selecting a dataset."""
    result = run_cli("datasets", "scopes")
    result["cache_backend"] = result["data"][0]["cache_backend"] if result["data"] else "missing"
    return result


@server.tool(annotations=READ)
def datasets_search(query: str, dataset_id: Identifier | None = None, region: str | None = None,
                    delay: int | None = None, universe: str | None = None,
                    limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Search cached field names and descriptions. Pass next_offset with the same filters for more matches."""
    args = flags(dataset_id=dataset_id, region=region, delay=delay, universe=universe)
    result = page(run_cli("datasets", "search", query_text(query), *args), limit, offset)
    if not result["total"]:
        scopes = datasets_scopes()
        result.update(cache_backend=scopes["cache_backend"], available_scopes=scopes["data"],
                      requested_scope=dict(region=region, delay=delay, universe=universe))
    return result


@server.tool(annotations=READ)
def datasets_show(dataset_id: Identifier, limit: Size = 50, region: str | None = None,
                  delay: int | None = None, universe: str | None = None, offset: Offset = 0) -> dict[str, object]:
    """Read fields for a known dataset_id such as analyst10. Follow next_offset to continue."""
    args = flags(limit=limit+offset, region=region, delay=delay, universe=universe)
    result = run_cli("datasets", "show", dataset_id, *args)
    return page(result, limit, offset, "rows", result["data"]["total"])


@server.tool(annotations=LIVE_WRITE)
def datasets_refresh(region: str = "USA", delay: int = 1, universes: list[str] | None = None,
                     dataset_id: Identifier | None = None, max_datasets: Positive | None = None,
                     incremental: bool = False) -> dict[str, object]:
    """Refresh the local field cache from BRAIN. Use one dataset_id and universe for a small update.
    incremental skips fully refreshed universes. Omit dataset_id and max_datasets for this mode. Returns operation_id.
    """
    if universes is not None and (not universes or any(not u.strip() or "," in u for u in universes)):
        raise ValueError("Specify at least one universe name, or omit universes.")
    return runs.start(["datasets", "refresh", *flags(region=region, delay=delay,
                       universes=",".join(universes) if universes else None,
                       dataset_id=dataset_id, max_datasets=max_datasets, incremental=incremental)])


@server.tool(annotations=WRITE)
def datasets_export_fields(dataset_id: Identifier, output: str, region: str | None = None,
                           delay: int | None = None, universe: str | None = None) -> dict[str, object]:
    """Write fields to a CSV in the MCP workspace, replacing the selected output file."""
    return run_cli("datasets", "export-fields", dataset_id, file_path(output, [".csv"], output=True),
                   *flags(region=region, delay=delay, universe=universe))


@server.tool(annotations=READ)
def templates_list(limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Discover saved and built-in templates. Pass the exact name to templates_show."""
    return page(run_cli("template", "list"), limit, offset)


@server.tool(annotations=READ)
def templates_show(name: str) -> dict[str, object]:
    """Read code, metadata and placeholder keys for generate_preview or evolution_run."""
    result = run_cli("template", "show", query_text(name))
    result["data"]["placeholders"] = _parse_placeholders(result["data"]["code"])
    return result


@server.tool(annotations=WRITE)
def templates_save(name: str, code: str | None = None, description: str = "", code_file: str | None = None) -> dict[str, object]:
    """Create or replace a named custom formula template. Supply inline code or a workspace text file."""
    if bool(code) == bool(code_file):
        raise ValueError("Supply exactly one of code and code_file.")
    path = file_path(code_file, [".txt", ".expr", ".py"]) if code_file else None
    return run_cli("template", "save", query_text(name), *flags(code=code, code_file=path, description=description))


@server.tool(annotations=WRITE)
def templates_delete(name: str) -> dict[str, object]:
    """Permanently delete the custom template with this exact name from templates_list."""
    return run_cli("template", "delete", query_text(name))


@server.tool(annotations=READ)
def generate_preview(pools: dict[str, list[str]], template_name: str | None = None,
                     template: str | None = None, limit: Size = 20, eliminate_dead: bool = True) -> dict[str, object]:
    """Preview formulas locally. Supply one template source and values for every placeholder, e.g. {"field":["volume"]}."""
    return run_cli("generate", "preview", *template_args(template, template_name, pools),
                   *flags(limit=limit, no_dead_code_elim=not eliminate_dead))


@server.tool(annotations=WRITE)
def generate_file(pools: dict[str, list[str]], template_name: str | None = None, template: str | None = None,
                  limit: Positive = 1000, output: str | None = None, eliminate_dead: bool = True,
                  settings: SimulationSettings | None = None) -> dict[str, object]:
    """Write a Python DATA file for simulations_validate or simulations_submit. Returns its path and strategy count."""
    path = file_path(output or f"generated_{uuid4().hex[:12]}.py", [".py"], output=True)
    return run_cli("generate", "file", *template_args(template, template_name, pools),
                   *flags(output=path, limit=limit, no_dead_code_elim=not eliminate_dead,
                          **(settings.model_dump() if settings else {})))


@server.tool(annotations=LIVE_READ)
def simulations_options(region: str | None = None, raw: bool = False) -> dict[str, object]:
    """Read official BRAIN simulation settings with the saved session. Supply region for its universe and delay choices."""
    result = run_cli("simulate", "options", *flags(region=region, raw=raw))
    if region and not raw:
        for key in ("universe_by_region", "delay_by_region", "neutralization_by_region"):
            result["data"].pop(key, None)
    return result


@server.tool(annotations=READ)
def simulations_validate(code: str | None = None, params: list[dict] | None = None,
                         params_file: str | None = None, settings: SimulationSettings | None = None,
                         meta_file: str | None = None) -> dict[str, object]:
    """Validate one expression, a batch of parameter objects, or a strategy file locally. Check data.valid before submission."""
    args = simulation_args(code, params, params_file, settings)
    meta = file_path(meta_file, [".json"]) if meta_file else None
    return run_cli("simulate", "validate-params", *args, *flags(meta_file=meta))


@server.tool(annotations=LIVE_WRITE)
def simulations_submit(mode: Literal["enqueue", "run"], job_id: Identifier | None = None,
                       code: str | None = None, params: list[dict] | None = None, params_file: str | None = None,
                       settings: SimulationSettings | None = None, meta_file: str | None = None,
                       concept: str | None = None, branch: str | None = None,
                       request_id: str | None = None) -> dict[str, object]:
    """Enqueue validated expressions for the worker, or run now. Both can use real BRAIN quota.
    Supply a unique request_id and reuse it for retries. Use a fresh ID for intentional reruns.
    To run an existing pending job pass only mode=run and job_id. Follow the job with simulations_inspect.
    """
    if job_id:
        if mode != "run" or any(x is not None for x in (params, code, params_file, settings, meta_file, concept, branch, request_id)):
            raise ValueError("For an existing job, supply only mode=run and job_id.")
        job = checked_job("simulate", job_id)
        if job["status"] != "pending":
            raise ValueError(f"Job is {job['status']}. Use simulations_inspect to check progress.")
    else:
        args = simulation_args(code, params, params_file, settings)
        meta = file_path(meta_file, [".json"]) if meta_file else None
        result = run_cli("simulate", "enqueue", *args,
                         *flags(concept=concept, branch=branch, meta_file=meta, request_id=request_id))
        job_id = result["data"]["job_id"]
        if mode == "enqueue" or result["data"]["status"] != "pending":
            return result["data"]
        job = checked_job("simulate", job_id)
        if job["status"] != "pending":
            return {**result["data"], "status": job["status"]}
    if (job.get("params") or {}).get("executor", "worker") == "worker" and worker_status()["data"]["running"]:
        return {"job_id": job_id, "status": job["status"], "executor": "worker"}
    return {"job_id": job_id, **runs.start(["simulate", "run", *flags(job_id=job_id)])}


def checked_job(group, job_id):
    job = run_cli(group, "status", job_id)["data"]
    if job.get("type") != group:
        raise ValueError(f"Use a {group} job_id from the corresponding list tool.")
    return job


@server.tool(annotations=READ)
def simulations_list(status: str | None = None, limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """List compact job summaries. Filter by one or more comma-separated statuses, e.g. pending,running."""
    return page(run_cli("simulate", "list", "--summary", *flags(status=status)), limit, offset)


@server.tool(annotations=READ)
def simulations_inspect(job_id: Identifier, view: Literal["status", "results", "details"] = "status",
                        limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Inspect a simulation by job_id. status gives counts, results pages metrics, UUID, input_index, label, meta and effective settings, details returns the full job manifest."""
    job = checked_job("simulate", job_id)
    if view != "results":
        return job if view == "details" else compact_job(job)
    result = run_cli("simulate", "results", job_id, *flags(limit=offset+limit))
    data = result["data"]
    data["job"] = compact_job(data["job"])
    return page(result, limit, offset, "rows", data.get("total", 0))


@server.tool(annotations=LIVE_WRITE)
def simulations_manage(action: Literal["stop", "reconcile", "cleanup_stale"], job_id: Identifier | None = None) -> dict[str, object]:
    """Request a job stop, recover completed items from BRAIN, or mark dead runners stopped.
    Only cleanup_stale accepts an omitted job_id, which scans all simulation jobs.
    """
    if job_id:
        checked_job("simulate", job_id)
    if action == "cleanup_stale":
        return run_cli("simulate", "cleanup-stale", *flags(job_id=job_id))
    if not job_id:
        raise ValueError(f"{action} requires a job_id from simulations_list.")
    if action == "reconcile":
        return runs.start(["simulate", "reconcile", job_id])
    return run_cli("simulate", "stop", job_id)


@server.tool(annotations=READ)
def alphas_list(status: Literal["candidate", "simulated", "promoted", "rejected", "failed"] | None = None,
                source: Literal["queued", "simulation", "ga", "template", "manual", "evolution", "backtest", "import", "unknown"] | None = None,
                min_sharpe: float | None = None, min_fitness: float | None = None,
                limit: Size = 20, offset: Offset = 0, platform_active: bool = False) -> dict[str, object]:
    """Shortlist registry entries using state, source and performance. Use alpha_hash or platform ID with alphas_inspect."""
    if platform_active:
        if any(v is not None for v in (status, source, min_sharpe, min_fitness)):
            raise ValueError("Local registry filters cannot be combined with platform_active.")
        snapshot = get_registry().active_snapshot()
        if not snapshot:
            raise ValueError("Use alphas_correlation action=sync_active first.")
        return page({"data": snapshot.pop("items"), **snapshot}, limit, offset)
    result = run_cli("alpha", "list", *flags(status=status, source=source, min_sharpe=min_sharpe,
                                             min_fitness=min_fitness, limit=offset+limit+1))
    rows = result["data"]
    result.update(data=rows[offset:offset+limit], next_offset=offset+limit if len(rows)>offset+limit else None)
    return result


@server.tool(annotations=READ)
def alphas_inspect(identifier: Identifier, view: Literal["details", "simulations", "events", "platform_alphas"] = "details",
                   limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Inspect an alpha by local hash or WQ ID. Select events, simulations or platform_alphas to page its history."""
    if view == "details":
        return run_cli("alpha", "show", identifier)
    result = run_cli("alpha", "history", identifier)
    history = result["data"]
    result["data"] = {view: history[view], "alpha_hash": history["alpha"]["alpha_hash"]}
    return page(result, limit, offset, view)


@server.tool(annotations=WRITE)
def alphas_review(identifier: Identifier, decision: Literal["promote", "reject"], reason: str | None = None) -> dict[str, object]:
    """Record a local registry decision and event. Reject requires a reason. This action does not submit to WQ."""
    if decision == "reject" and not (reason or "").strip():
        raise ValueError("Supply a reason for rejecting this alpha.")
    return run_cli("alpha", decision, identifier, *flags(reason=reason))


@server.tool(annotations=LIVE_WRITE)
def alphas_pnl(identifier: Identifier, format: Format = "json", output: str | None = None,
               include_records: bool = False) -> dict[str, object]:
    """Fetch and save daily PnL for a completed alpha. Poll operations_status for the file and optional paged records."""
    path = file_path(output, ["."+format], output=True) if output else None
    return runs.start(["alpha", "pnl", identifier, *flags(format=format, output=path, include_records=include_records)])


@server.tool(annotations=LIVE_WRITE)
def alphas_correlation(identifier: Identifier | None = None, targets: list[Identifier] | None = None,
                       targets_file: str | None = None, field: str = "pnl", min_overlap: Annotated[int, Field(ge=2)] = 2,
                       refresh_pnl: bool = False, transform: Literal["diff", "raw"] | None = None,
                       target_scope: Literal["active"] | None = None,
                       action: Literal["compute", "sync_active", "record", "history", "pending"] = "compute",
                       kind: Literal["self", "prod"] = "self",
                       result_status: Literal["complete", "computing", "rate_limited", "failed", "unknown"] = "complete",
                       value: float | None = None, retry_after: Positive | None = None,
                       error_code: str | None = None, limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Compare daily PnL with target IDs, reading cached series first. Missing series are fetched and saved.
    action=sync_active updates the platform snapshot. target_scope=active uses the saved IDs.
    record/history use one platform identifier, pending uses targets or active. These three actions
    only access local manual records for kind=self or prod. No platform check is triggered.
    pnl uses first differences over matching intervals by default. Use transform=raw for levels.
    Supply a target list or a workspace text/JSON file. Poll operations_status for correlations and overlapping dates.
    """
    if action == "sync_active":
        return runs.start(["alpha", "list", "--sync-active"])
    if action != "pending" and not identifier:
        raise ValueError("Supply an alpha identifier.")
    if action == "record":
        return {"data": get_registry().record_platform_correlation(
            identifier, kind, result_status, value, retry_after=retry_after, error_code=error_code)}
    if action == "history":
        return page({"data": get_registry().platform_history(identifier, kind)}, limit, offset)
    ids = list(targets or [])
    if targets_file:
        path = Path(file_path(targets_file, [".txt", ".json"]))
        content = path.read_text(encoding="utf-8")
        if content.lstrip().startswith("["):
            loaded = json.loads(content)
        else:
            loaded = [line.strip() for line in content.splitlines()
                      if line.strip() and not line.lstrip().startswith("#")]
        ids.extend(loaded)
    if (not ids and not target_scope) or any(not isinstance(i, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", i) for i in ids):
        raise ValueError("Supply target alpha IDs from alphas_list, one per entry.")
    if ids and target_scope:
        raise ValueError("Supply targets or target_scope separately.")
    if action == "pending":
        if target_scope:
            snapshot = get_registry().active_snapshot()
            if not snapshot:
                raise ValueError("Sync active alphas first.")
            ids = [i["alpha_id"] for i in snapshot["items"]]
        return page({"data": get_registry().pending_correlations(ids, kind)}, limit, offset)
    return runs.start(["alpha", "correlation", identifier, *ids,
                       *flags(field=field, target_scope=target_scope, transform=transform, min_overlap=min_overlap, refresh_pnl=refresh_pnl)])


@server.tool(annotations=READ)
def backtests_list(limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Discover saved backtest CSVs. Pass the returned filename to backtests_analyze."""
    return page(run_cli("backtest", "list"), limit, offset)


@server.tool(annotations=READ)
def backtests_analyze(file: str, view: Literal["summary", "filter", "score", "diversity"] = "summary",
                      sharpe_min: float | None = None, fitness_min: float | None = None, passed_only: bool = False,
                      universe: str | None = None, neutralization: str | None = None, min_hamming: Ratio = 0.5,
                      limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Inspect a CSV, filter by metrics, rank by composite score, or select diverse candidates by formula tokens.
    Metric filters apply to view=filter. Use min_hamming with diversity.
    """
    path = file_path(file, [".csv"], source="data")
    filters = flags(sharpe_min=sharpe_min, fitness_min=fitness_min, passed_only=passed_only,
                    universe=universe, neutralization=neutralization)
    if filters and view != "filter":
        raise ValueError("Use view=filter with metric, pass, universe or neutralization filters.")
    if view == "summary":
        result = run_cli("backtest", "show", path, *flags(limit=limit+offset))
        return page(result, limit, offset, "head", result["data"]["rows"])
    if view == "diversity":
        # top limits selection itself. One extra candidate establishes whether another page exists.
        result = run_cli("backtest", view, path, *flags(top=offset+limit+1, min_hamming=min_hamming))
        rows = result["data"]["rows"]
        result["data"] = {"rows": rows[offset:offset+limit]}
        result["next_offset"] = offset+limit if len(rows)>offset+limit else None
        return result
    return page(run_cli("backtest", view, path, *filters), limit, offset, "rows")


@server.tool(annotations=WRITE)
def backtests_export(file: str, output: str, format: Format = "csv") -> dict[str, object]:
    """Save a complete backtest CSV as CSV or JSON in the MCP workspace. Replaces the named output file."""
    return run_cli("backtest", "export", file_path(file, [".csv"], source="data"),
                   *flags(output=file_path(output, ["."+format], output=True), format=format))


@server.tool(annotations=LIVE_WRITE)
def evolution_run(mode: Literal["local", "enqueue", "from_backtest", "auto_run"],
                  pools: dict[str, list[str]], template_name: str | None = None, template: str | None = None,
                  evolution: EvolutionSettings | None = None, backtest_file: str | None = None,
                  top_seed: Positive = 10, rounds: Positive = 3, settings: SimulationSettings | None = None) -> dict[str, object]:
    """Evolve template candidates locally, enqueue a local evolution, seed from a backtest CSV, or auto_run real BRAIN simulations.
    Only auto_run consumes simulation quota. Poll operations_status for completed output or evolution_list for active jobs.
    """
    args = template_args(template, template_name, pools)
    tuning = (evolution or EvolutionSettings()).model_dump()
    if mode == "from_backtest":
        if not backtest_file:
            raise ValueError("Supply backtest_file from backtests_list for mode=from_backtest.")
        if evolution and evolution.model_fields_set & {"mutation_rate", "diversity_weight"}:
            raise ValueError("from_backtest supports pop_size, generations and top_k.")
        args.append(file_path(backtest_file, [".csv"], source="data"))
        args.extend(flags(top_seed=top_seed))
    elif backtest_file or top_seed != 10:
        raise ValueError("Use mode=from_backtest with backtest_file or top_seed.")
    if mode == "auto_run":
        defaults = {"decay": 4, "delay": 1, "neutralization": "SUBINDUSTRY", "region": "USA",
                    "truncation": 0.08, "universe": "TOP3000"}
        defaults.update(settings.model_dump(exclude_none=True) if settings else {})
        args.extend(flags(rounds=rounds, **defaults))
    elif settings is not None or rounds != 3:
        raise ValueError("Use mode=auto_run to specify simulation settings or rounds.")
    args.extend(flags(**tuning))
    if mode == "enqueue":
        return run_cli("evolution", "run", *args, "--detach")
    command = {"local": "run", "auto_run": "auto-run", "from_backtest": "from-backtest"}[mode]
    return runs.start(["evolution", command, *args])


@server.tool(annotations=READ)
def evolution_list(limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Find evolution job IDs and current progress, including auto-run jobs."""
    result = page(run_cli("evolution", "list"), limit, offset)
    result["data"] = [compact_job(job) for job in result["data"]]
    return result


@server.tool(annotations=READ)
def evolution_inspect(job_id: Identifier, view: Literal["status", "results", "details"] = "status",
                      limit: Size = 20, offset: Offset = 0) -> dict[str, object]:
    """Read evolution progress or page ranked candidates. details returns the full stored manifest."""
    job = checked_job("evolution", job_id)
    if view != "results":
        return compact_job(job) if view == "status" else job
    result = run_cli("evolution", "results", job_id)
    data = result["data"]
    data["job"] = compact_job(data["job"])
    # Auto-run persists a summary containing several arrays; normal evolution saves a list.
    if isinstance(data["results"], dict):
        result["data"] = bounded(data, limit, offset)
        return result
    return page(result, limit, offset, "results")


@server.tool(annotations=WRITE)
def evolution_stop(job_id: Identifier) -> dict[str, object]:
    """Request the named evolution job to stop. Inspect status to check when it has stopped."""
    checked_job("evolution", job_id)
    return run_cli("evolution", "stop", job_id)


@server.tool(annotations=LIVE_WRITE)
def telegram_notify(report: Literal["status", "progress"], job_id: Identifier | None = None) -> dict[str, object]:
    """Send a real message to the configured Telegram chat. Use progress with an optional simulation job_id."""
    if report == "status" and job_id:
        raise ValueError("Use report=progress to send a specific job's progress.")
    return run_cli("telegram", report, *flags(job_id=job_id))


@server.tool(annotations=LIVE_WRITE)
def telegram_chat_id(limit: Size = 20, write_env: bool = False) -> dict[str, object]:
    """Discover chats from recent bot updates. Set write_env only to make the newest chat the configured destination."""
    return run_cli("telegram", "chat-id", *flags(limit=limit, write_env=write_env))


@server.tool(annotations=LIVE_WRITE)
def telegram_poll(once: bool = True, poll_timeout: Positive = 60, log_level: LogLevel = "INFO") -> dict[str, object]:
    """Handle one Telegram update cycle or run continuously. The worker includes this poller; start only one.
    Returns an operation_id for operations_status and operations_stop_service.
    """
    return runs.start(["telegram", "run", *flags(once=once, poll_timeout=poll_timeout, log_level=log_level)])


@server.tool(annotations=READ)
def worker_status() -> dict[str, object]:
    """Check the persistent worker's PID, polling interval and start time."""
    return run_cli("worker", "status")


@server.tool(annotations=LIVE_WRITE)
def worker_start(poll_interval: Positive = 3, log_level: LogLevel = "INFO") -> dict[str, object]:
    """Start the persistent worker to execute pending simulations and handle Telegram. May consume BRAIN quota.
    Returns an operation_id. Use worker_status for readiness or operations_stop_service to request shutdown.
    """
    return runs.start(["worker", "run", *flags(poll_interval=poll_interval, log_level=log_level)])


def bounded(value, limit, offset=0):
    """Page each top-level collection; nested samples start at zero."""
    if isinstance(value, dict):
        return {key: bounded(item, limit, offset) for key, item in value.items()}
    if isinstance(value, list):
        end = offset + limit
        return {"items": [bounded(row, min(limit, 3)) for row in value[offset:end]],
                "total": len(value), "next_offset": end if end < len(value) else None}
    return value


@server.tool(annotations=READ)
def operations_status(operation_id: str, limit: Size = 10, offset: Offset = 0) -> dict[str, object]:
    """Poll an MCP background command across client restarts. Completed receipts include a full local JSON file
    and paged result arrays. A failed receipt contains the CLI error. An operation_id differs from a BRAIN job_id.
    """
    directory = runs.directory_for(operation_id)
    receipt = json.loads((directory / "state.json").read_text())
    receipt["operation_id"] = operation_id
    pid = receipt.get("supervisor_pid")
    if pid and receipt["status"] == "running":
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            receipt.update(status="interrupted", error="Runner exited. Inspect the job before retrying.")
    if receipt["status"] == "done":
        output = directory / "output.json"
        if output.stat().st_size:
            data = runs.decode_result(output.read_text(), 0)["data"]
            if isinstance(data, dict) and data.get("type") in ("simulate", "evolution"):
                data = compact_job(data)
            receipt.update(result=bounded(data, limit, offset), output_file=str(output))
    return receipt


@server.tool(annotations=WRITE)
def operations_stop_service(operation_id: str) -> dict[str, object]:
    """Request shutdown of a worker or Telegram poller started by MCP. For research jobs use the job-specific stop tool."""
    directory = runs.directory_for(operation_id)
    receipt = operations_status(operation_id)
    if receipt["command"] not in ("worker run", "telegram run"):
        raise ValueError("Only worker and Telegram service operations accept this stop request.")
    if receipt["status"] in ("starting", "running"):
        (directory / "stop").touch()
        return {"operation_id": operation_id, "status": "stop_requested"}
    return receipt


def main():
    server.run(transport="stdio")


if __name__ == "__main__":
    main()
