"""Local stdio MCP interface to the Brain Toolbox CLI."""
import json
from pathlib import Path
import subprocess
import sys

from mcp.server.fastmcp import FastMCP

from cli_services import _parse_placeholders

ROOT = Path(__file__).resolve().parent
server = FastMCP("brain-viewer")


def run_cli(*args: str) -> dict[str, object]:
    proc = subprocess.run(
        [sys.executable, str(ROOT / "brain_cli.py"), "--json", *args],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=30,
    )
    try:
        result = json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError(f"CLI returned invalid JSON (exit {proc.returncode})") from exc
    if proc.returncode or not result["ok"]:
        raise RuntimeError(json.dumps(result, ensure_ascii=False))
    return result


def query_text(value: str) -> str:
    if not value.strip() or value.startswith("-"):
        raise ValueError("Expected nonempty text that does not begin with a dash")
    return value


def page_results(result: dict, limit: int, offset: int) -> dict:
    if limit < 1 or offset < 0:
        raise ValueError("Use limit >= 1 and offset >= 0. Start with offset=0.")
    matches = result["data"]
    end = offset + limit
    result.update(data=matches[offset:end], total=len(matches),
                  next_offset=end if end < len(matches) else None)
    return result


@server.tool()
def operators_show(name: str) -> dict[str, object]:
    """Look up an exact operator name from operators_search, e.g. ts_rank, for its signature and documentation."""
    return run_cli("operators", "show", query_text(name))


@server.tool()
def operators_search(query: str, category: str | None = None,
                     limit: int = 20, offset: int = 0) -> dict[str, object]:
    """Find operator names by keyword and optional category. Pass next_offset for more matches or use operators_show for documentation."""
    args = ["operators", "search", query_text(query)]
    if category is not None:
        args.extend(["--category", query_text(category)])
    return page_results(run_cli(*args), limit, offset)


@server.tool()
def templates_list(limit: int = 20, offset: int = 0) -> dict[str, object]:
    """Discover local template names for templates_show. Pass next_offset as offset for another page."""
    return page_results(run_cli("template", "list"), limit, offset)


def dataset_filters(region: str | None, delay: int | None, universe: str | None) -> list[str]:
    args = []
    for key, value in (("region", region), ("delay", delay), ("universe", universe)):
        if value is not None:
            args.append(f"--{key}={value}")
    return args


@server.tool()
def datasets_search(query: str, dataset_id: str | None = None, region: str | None = None,
                    delay: int | None = None, universe: str | None = None,
                    limit: int = 20, offset: int = 0) -> dict[str, object]:
    """Search cached fields. Pass next_offset as offset with the same filters for the next page."""
    args = dataset_filters(region, delay, universe)
    if dataset_id is not None:
        args.append(f"--dataset-id={dataset_id}")
    result = run_cli("datasets", "search", query_text(query), *args)
    return page_results(result, limit, offset)


@server.tool()
def datasets_show(dataset_id: str, limit: int = 50, region: str | None = None,
                  delay: int | None = None, universe: str | None = None) -> dict[str, object]:
    """Inspect sample fields from a known dataset_id, e.g. analyst10. Use datasets_search to locate a specific field."""
    if limit < 1:
        raise ValueError("limit must be positive")
    return run_cli("datasets", "show", query_text(dataset_id), f"--limit={limit}",
                   *dataset_filters(region, delay, universe))


@server.tool()
def templates_show(name: str) -> dict[str, object]:
    """Read code, placeholders and metadata. Example generate_preview arguments:
    {"template_name":"[Default] Basic ts_rank","pools":{"field":["volume"]}}
    """
    result = run_cli("template", "show", query_text(name))
    data = result["data"]
    data["placeholders"] = _parse_placeholders(data["code"])
    return result


@server.tool()
def generate_preview(pools: dict[str, list[str]], template_name: str | None = None,
                     template: str | None = None, limit: int = 20,
                     eliminate_dead: bool = True) -> dict[str, object]:
    """Render local strategy formulas without submitting a simulation. Supply template_name or inline template and one pool per placeholder from templates_show. Set limit to bound the number of previews."""
    if bool(template_name) == bool(template):
        raise ValueError("Supply exactly one of template_name and template")
    if limit < 1:
        raise ValueError("limit must be positive")
    if template_name:
        template = templates_show(template_name)["data"]["code"]
    required = _parse_placeholders(template)
    missing = sorted(set(required) - pools.keys())
    unexpected = sorted(pools.keys() - set(required))
    if missing or unexpected:
        example = {key: pools.get(key) or ["volume" if key == "field" else "value"] for key in required}
        raise ValueError(f"Missing pools: {missing}. Unexpected pools: {unexpected}. "
                         f"Example pools: {json.dumps(example, ensure_ascii=False)}")
    source = f"--template={template}"
    args = [source, f"--limit={limit}"]
    for name, values in pools.items():
        if not name.isidentifier() or not values or any(not v.strip() or "," in v for v in values):
            raise ValueError("Pools require identifier keys and nonempty, comma-free values")
        args.append(f"--pool={name}={','.join(values)}")
    if not eliminate_dead:
        args.append("--no-dead-code-elim")
    return run_cli("generate", "preview", *args)


@server.tool()
def backtests_list(limit: int = 20, offset: int = 0) -> dict[str, object]:
    """Discover local backtest files. An empty page with total=0 means there are no saved results. Pass next_offset as offset for another page."""
    return page_results(run_cli("backtest", "list"), limit, offset)


if __name__ == "__main__":
    server.run(transport="stdio")
