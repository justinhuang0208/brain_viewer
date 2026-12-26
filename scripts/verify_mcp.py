"""Repeatable stdio workflow checks. Local writes use a disposable project copy with no real credentials."""
import argparse
import asyncio
import csv
from collections import Counter
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import time

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parents[1]


@asynccontextmanager
async def connect(root, *, live_cache=False):
    env = dict(os.environ)
    env.pop("BRAIN_MCP_WORKSPACE", None)
    env["BRAIN_VIEWER_HOME"] = str(root.resolve())
    if root != ROOT:
        env["BRAIN_ALPHA_REGISTRY_PATH"] = str(root.resolve() / ".brain_cli" / "alphas.sqlite")
        if (root / "transport/sitecustomize.py").is_file():
            env["PYTHONPATH"] = str(root / "transport")
        for key in list(env):
            if key.startswith("TELEGRAM_"):
                del env[key]
        # Keep the disposable fixture offline even if a command attempts remote access.
        if not live_cache:
            env.update(HTTPS_PROXY="http://127.0.0.1:1", HTTP_PROXY="http://127.0.0.1:1", NO_PROXY="")
    installed = env.get("BRAIN_TEST_SERVER")
    params = StdioServerParameters(command=installed or sys.executable,
        args=[] if installed else [str(root / "brain_mcp.py")], cwd=root, env=env)
    with tempfile.TemporaryFile(mode="w+") as log:
        async with stdio_client(params, errlog=log) as streams, ClientSession(*streams) as client:
            await client.initialize()
            yield client


async def verify(report, live):
    tools_used = Counter()
    def caller(client):
        async def call(tool_name, *, expect_error=False, **arguments):
            tick = time.monotonic()
            result = await client.call_tool(tool_name, arguments)
            tools_used[tool_name] += 1
            text = result.content[0].text if result.content else ""
            report["calls"].append({"tool": tool_name, "seconds": round(time.monotonic()-tick, 2),
                                    "error": result.isError, "expected_error": expect_error,
                                    "response_chars": len(text)})
            assert bool(result.isError) == expect_error, (tool_name, text[:600])
            return text if expect_error else result.structuredContent
        return call

    async def finish(call, receipt, expected="done"):
        for _ in range(120):
            state = await call("operations_status", operation_id=receipt["operation_id"])
            if state["status"] not in ("running", "starting"):
                assert state["status"] == expected, state
                return state
            await asyncio.sleep(0.25)
        raise AssertionError(f"Operation did not finish: {receipt}")

    with tempfile.TemporaryDirectory(prefix="brain-mcp-") as tmp:
        root = Path(tmp)
        if not os.environ.get("BRAIN_TEST_SERVER"):
            shutil.copytree(ROOT / "brain_viewer", root / "brain_viewer")
            shutil.copyfile(ROOT / "brain_mcp.py", root / "brain_mcp.py")
        # These deliberately fictional entries are independent of login state and local caches.
        docs = root / "operators/docs"
        docs.mkdir(parents=True)
        (root / "operators/operators.json").write_text(json.dumps([{
            "name": "fixture_shift", "category": "Example", "definition": "fixture_shift(x)",
            "description": "Move a toy counter forward by one.", "scope": ["DEMO"]
        }]), encoding="utf-8")
        (docs / "fixture_shift.json").write_text(
            json.dumps({"example": "fixture_shift(2) = 3"}), encoding="utf-8")
        (root / "datasets").mkdir()
        (root / "data").mkdir()
        (root / "datasets/toy_fields_formatted.csv").write_text(
            "Field,Description,Type,Coverage,Users,Alphas\n"
            "toy_counter,Counter in a fictional game,MATRIX,90%,4,3\n"
            "toy_steps,Steps in a fictional game,VECTOR,80%,2,1\n", encoding="utf-8")
        (root / "datasets/scoped_fields_formatted.csv").write_text(
            "Field,Region,Delay,Universe\nclose,USA,0,TOP500\nopen,ASI,1,TOP100\n")
        csv_data = ("code,passed,sharpe,fitness,turnover,universe,neutralization\n"
                    "rank(volume),PASS,1.8,1.2,0.1,TOP3000,SUBINDUSTRY\n"
                    "rank(close),FAIL,0.3,0.2,0.2,TOP3000,SUBINDUSTRY\n")
        (root / "data/example.csv").write_text(csv_data)
        multiline = "a = ts_mean(close, 5);\nrank(a)"
        with (root / "data/ties.csv").open("w", encoding="utf-8-sig", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(["code", "sharpe"])
            writer.writerow([multiline, 2])
            writer.writerows((f"x{i}", 2 if i % 4 == 0 else 1) for i in range(1, 20))
        async with connect(root) as client:
            call = caller(client)
            tools = (await client.list_tools()).tools
            report["tools"] = sorted(t.name for t in tools)
            assert all(t.description and t.annotations and t.inputSchema for t in tools)
            # Check the published command map against the parser and the actual MCP catalog.
            sys.path.insert(0, str(ROOT))
            from argparse import _SubParsersAction
            from brain_viewer.brain_cli import build_parser

            def commands(parser):
                return next(a.choices for a in parser._actions if isinstance(a, _SubParsersAction))

            groups = commands(build_parser())
            documented = set()
            for line in (ROOT / "README.md").read_text().splitlines():
                if line.startswith("| "):
                    group, names, *rest = (cell.strip() for cell in line.strip("|").split("|"))
                    if group in groups:
                        documented.update((group, name) for name in names.split(", "))
                        # Only the leading list names tools. Later code spans describe arguments.
                        tool_list = re.match(r"`[^`]+`(?:,\s*`[^`]+`)*(?=$|[ ;])", rest[0])
                        assert tool_list, line
                        named_tools = set(re.findall(r"`([^`]+)`", tool_list.group()))
                        assert named_tools.issubset(report["tools"]), line
            actual = {(group, name) for group, parser in groups.items() for name in commands(parser)}
            assert documented == actual, documented.symmetric_difference(actual)
            report["cli_commands"] = sum(len(set(commands(p).values())) for p in groups.values())
            report["cli_groups"] = sorted(groups)
            assert (await call("auth_status"))["data"]["status"] == "not_logged_in"
            await call("auth_login", action="complete", expect_error=True)
            catalog = await call("datasets_list")
            assert any(row["dataset_id"] == "toy" for row in catalog["data"])
            rows = (await call("datasets_show", dataset_id="toy", limit=1))["data"]["rows"]
            field = rows[0]["Field"]
            assert field in {"toy_counter", "toy_steps"}
            assert (await call("datasets_search", query=field, limit=1))["data"]
            assert (await call("datasets_scopes"))["cache_backend"] == "legacy_csv"
            exported = (await call("datasets_export_fields", dataset_id="toy", output="fields.csv"))["data"]
            assert Path(exported["output"]).is_file()
            scope = dict(dataset_id="scoped", region="USA", delay=0)
            scoped = (await call("datasets_show", **scope))["data"]["rows"]
            assert [row["Field"] for row in scoped] == ["close"]
            assert (await call("datasets_export_fields", **scope, output="scoped.csv"))["data"]["rows"] == 1
            await call("operators_search", limit=101, expect_error=True)
            assert (await call("operators_search", query="fixture_shift"))["data"]
            operator = (await call("operators_show", name="fixture_shift"))["data"]
            assert operator["name"] == "fixture_shift"
            assert operator["doc"]["example"] == "fixture_shift(2) = 3"
            await call("templates_save", name="[Default] Basic rank", code="x", expect_error=True)
            await call("templates_save", name="verify", code="rank({field})")
            assert (await call("templates_list"))["total"] > 0
            assert (await call("templates_show", name="verify"))["data"]["placeholders"] == ["field"]
            recipe = {"template_name": "verify", "pools": {"field": ["volume", "close"]}}
            rendered = (await call("generate_preview", **recipe))["data"]
            assert {r["code"] for r in rendered} == {"rank(volume)", "rank(close)"}
            await call("generate_preview", template_name="verify", pools={}, expect_error=True)
            params = (await call("generate_file", **recipe))["data"]["output"]
            assert (await call("simulations_validate", params_file=params))["data"]["valid"]
            assert not (await call("simulations_validate", params=[]))["data"]["valid"]
            await call("simulations_submit", mode="enqueue", params=[{"code": "x", "neutralization": None}],
                       expect_error=True)
            submission = dict(mode="enqueue", params_file=params, concept="verification", request_id="verify-queue")
            queued = await call("simulations_submit", **submission)
            job_id = queued["job_id"]
            assert (await call("simulations_submit", **submission))["job_id"] == job_id
            await call("simulations_submit", mode="enqueue", code="rank(close)", request_id="verify-queue",
                       expect_error=True)
            assert (await call("simulations_list"))["data"][0]["id"] == job_id
            assert (await call("simulations_inspect", job_id=job_id))["status"] == "pending"
            assert (await call("simulations_inspect", job_id=job_id, view="results"))["data"]["rows"] == []
            await call("simulations_manage", job_id=job_id, action="stop")
            assert (await call("simulations_inspect", job_id=job_id))["status"] == "stopped"
            await call("simulations_manage", job_id=job_id, action="cleanup_stale")
            listing = (await call("backtests_list"))["data"]
            counts = {item["file"]: item["rows"] for item in listing}
            assert counts == {"example.csv": 2, "ties.csv": 20}, counts
            tied = await call("backtests_analyze", file="ties.csv", view="score", limit=2)
            assert tied["total"] == counts["ties.csv"]
            assert [(row["code"], row["composite_score"]) for row in tied["data"]["rows"]] == [
                (multiline, 0.4), ("x4", 0.4)]
            for view in ("summary", "filter", "score", "diversity"):
                result = await call("backtests_analyze", file="example.csv", view=view, limit=1)
                rows = result["data"]["head" if view == "summary" else "rows"]
                assert len(rows) == 1 and rows[0]["code"] == "rank(volume)"
            path = (await call("backtests_export", file="example.csv", output="ranked.json", format="json"))["data"]["output"]
            assert len(json.loads(Path(path).read_text())) == 2
            await call("backtests_export", file="example.csv", output="../escape.csv", expect_error=True)
            alpha = (await call("alphas_list", limit=1))["data"][0]["alpha_hash"]
            assert (await call("alphas_inspect", identifier=alpha))["data"]["alpha_hash"] == alpha
            for decision in ("promote", "reject"):
                await call("alphas_review", identifier=alpha, decision=decision, reason="test fixture")
            history = await call("alphas_inspect", identifier=alpha, view="events")
            assert len(history["data"]["events"]) >= 2
            await call("alphas_correlation", identifier=alpha, targets=[], expect_error=True)
            await finish(call, await call("alphas_pnl", identifier=alpha), expected="failed")
            settings = {"pop_size": 4, "generations": 1, "top_k": 2}
            run = await call("evolution_run", mode="local", evolution=settings, **recipe)
        # Reconnect to a new stdio process and finish the operation by its original ID.
        async with connect(root) as client:
            call = caller(client)
            finished = await finish(call, run)
            assert finished["result"]["status"] == "done"
            evo = (await call("evolution_list"))["data"][0]["id"]
            assert (await call("evolution_inspect", job_id=evo, view="results"))["data"]["results"]
            queued = (await call("evolution_run", mode="enqueue", evolution=settings, **recipe))["data"]
            await call("evolution_stop", job_id=queued["job_id"])
            assert (await call("evolution_inspect", job_id=queued["job_id"]))["status"] == "stopped"
            seeded = await finish(call, await call("evolution_run", mode="from_backtest", backtest_file="example.csv",
                                                    evolution=settings, **recipe))
            assert seeded["result"]["matched"] == 2
            await call("templates_delete", name="verify")
            await call("templates_show", name="verify", expect_error=True)
            for tool in ("operators_refresh", "datasets_refresh"):
                state = await finish(call, await call(tool), expected="failed")
                assert state["error"]
            await call("telegram_notify", report="status", expect_error=True)
            await call("telegram_chat_id", expect_error=True)
            await finish(call, await call("telegram_poll", once=True, poll_timeout=1), expected="failed")
            # A clean empty queue prevents the service lifecycle check from executing pending research.
            for file in (root / ".brain_cli/jobs").glob("*.json"):
                job = json.loads(file.read_text())
                if job["type"] == "simulate":
                    job["status"] = "stopped"
                    file.write_text(json.dumps(job))
            service = await call("worker_start", poll_interval=1)
            try:
                for _ in range(15):
                    if (await call("worker_status"))["data"]["running"]:
                        break
                    await asyncio.sleep(0.3)
                else:
                    raise AssertionError("Worker did not start")
                await finish(call, await call("telegram_poll"), expected="failed")
            finally:
                await call("operations_stop_service", operation_id=service["operation_id"])
                await finish(call, service, expected="stopped")
            assert not (await call("worker_status"))["data"]["running"]
            await call("simulations_options", expect_error=True)
    # No catalogs or credentials from the previous scenario may leak into first run.
    with tempfile.TemporaryDirectory(prefix="brain-first-run-") as tmp:
        root = Path(tmp)
        if not os.environ.get("BRAIN_TEST_SERVER"):
            shutil.copytree(ROOT / "brain_viewer", root / "brain_viewer")
            shutil.copyfile(ROOT / "brain_mcp.py", root / "brain_mcp.py")
        async with connect(root) as client:
            call = caller(client)
            assert (await call("auth_status"))["data"]["status"] == "not_logged_in"
            assert (await call("datasets_list"))["data"] == []
            assert (await call("operators_search"))["data"] == []
            assert (await call("simulations_validate", code="rank(volume)"))["data"]["valid"]
        # Exercise external writes against deterministic HTTP responses and inspect persisted results.
        (root / "transport").mkdir()
        shutil.copyfile(ROOT / "scripts/mcp_fixture_http.py", root / "transport/sitecustomize.py")
        (root / "credentials.json").write_text(json.dumps({"email": "fixture", "password": "fixture"}))
        (root / ".env").write_text("TELEGRAM_BOT_TOKEN=fixture\nTELEGRAM_CHAT_ID=42\n")
        async with connect(root) as client:
            call = caller(client)
            pending = await call("auth_login", send_to_telegram=True)
            assert pending["telegram_message_id"] == 123
            auth = (await call("auth_status"))["data"]
            assert auth["persona_created_at"] and auth["next_action"] == "complete"
            renewed = await call("auth_login", action="renew", send_to_telegram=True)
            assert renewed["persona_url"] != pending["persona_url"]
            assert (await call("auth_login", action="complete"))["status"] == "logged_in"
            await finish(call, await call("operators_refresh", metadata_only=True))
            assert (await call("operators_search"))["total"] == 1
            await finish(call, await call("datasets_refresh", dataset_id="example", universes=["TOP3000"]))
            assert (await call("datasets_show", dataset_id="example"))["data"]["rows"][0]["Field"] == "close"
            run = dict(mode="run", request_id="verify-run", params=[{"code": "rank(volume)", "label": "volume"}])
            simulation = await call("simulations_submit", **run)
            await finish(call, simulation)
            retry = await call("simulations_submit", **run)
            assert retry["job_id"] == simulation["job_id"] and retry["status"] == "done"
            assert "operation_id" not in retry
            result = await call("simulations_inspect", view="results", job_id=simulation["job_id"])
            assert result["data"]["rows"][0]["sharpe"] == 1.8
            assert result["data"]["rows"][0]["label"] == "volume"
            await finish(call, await call("simulations_manage", action="reconcile", job_id=simulation["job_id"]))
            auto = await call("evolution_run", mode="auto_run", template="rank({field})",
                              pools={"field": ["volume"]}, rounds=1, evolution={"generations": 1, "top_k": 1})
            receipt = await finish(call, auto)
            assert receipt["result"]["rounds_completed"] == 1 and receipt["result"]["status"] == "ok", receipt
            summary = await call("evolution_inspect", job_id=receipt["result"]["job_id"], view="results")
            assert summary["data"]["results"]["final_results"]["total"] == 1
            pnl = await finish(call, await call("alphas_pnl", identifier="Example1", include_records=True))
            assert pnl["result"]["record_count"] == 3
            corr = await finish(call, await call("alphas_correlation", identifier="Example1", targets=["Example2"]))
            assert corr["result"]["correlations"]["items"][0]["correlation"] > 0.999
            assert corr["result"]["transform"] == "diff"
            await finish(call, await call("alphas_correlation", action="sync_active"))
            assert (await call("alphas_list", platform_active=True))["total"] == 2
            await call("alphas_correlation", action="record", identifier="Example1", value=0.33)
            todo = await call("alphas_correlation", action="pending", target_scope="active")
            assert [row["alpha_id"] for row in todo["data"]] == ["Example2"]
            assert (await call("telegram_chat_id", write_env=True))["data"]["selected_chat_id"] == "42"
            for name in ("progress", "status"):
                assert (await call("telegram_notify", report=name))["data"]["status"] == "sent"
            await finish(call, await call("telegram_poll", once=True, poll_timeout=1))
        async with connect(root) as client:
            call = caller(client)
            assert (await call("operators_show", name="rank"))["data"]["name"] == "rank"
            assert (await call("datasets_show", dataset_id="example"))["data"]["rows"][0]["Field"] == "close"
            report["first_run"] = "empty home, mock login, refresh, mock simulation and restart passed"
    assert set(tools_used) == set(report["tools"])
    if live:
        async with connect(ROOT) as client:
            call = caller(client)
            assert (await call("auth_status"))["data"]["status"] == "logged_in"
            result = (await call("simulations_options", region="USA"))["data"]
            assert result["status"] == "ok" and "TOP3000" in json.dumps(result)
            report["live"] = {"login": "logged_in", "region": "USA", "universe": "TOP3000", "source": result["source"]}
        # Read live catalogs into a private, disposable cache using the existing session.
        with tempfile.TemporaryDirectory(prefix="brain-mcp-live-") as tmp:
            root = Path(tmp)
            shutil.copytree(ROOT / "brain_viewer", root / "brain_viewer")
            shutil.copyfile(ROOT / "brain_mcp.py", root / "brain_mcp.py")
            for name in ("credentials.json", "session.pkl", "login_time.pkl"):
                (root / name).symlink_to(ROOT / name)
            async with connect(root, live_cache=True) as client:
                call = caller(client)
                await finish(call, await call("operators_refresh", metadata_only=True))
                assert (await call("operators_show", name="rank"))["data"]["name"] == "rank"
                await finish(call, await call("datasets_refresh", dataset_id="pv1", region="USA",
                                               delay=1, universes=["TOP3000"]))
                found = await call("datasets_search", query="volume", dataset_id="pv1", universe="TOP3000")
                field = next(row["field"] for row in found["data"] if row["field"] == "volume")
                preview = await call("generate_preview", template="rank({field})", pools={"field": [field]})
                formula = preview["data"][0]["code"]
                assert (await call("simulations_validate", code=formula))["data"]["valid"]
                report["live"].update(dataset="pv1", field=field, operator="rank", validated_formula=formula)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Verify saved cookies and read live simulation settings, operators, and pv1 fields from BRAIN.")
    parser.add_argument("--report", type=Path, default=ROOT / ".brain_cli/mcp_verification.json")
    args = parser.parse_args()
    if args.live and os.environ.get("BRAIN_TEST_SERVER"):
        parser.error("Use the source checkout for --live")
    report = {"passed": False, "calls": []}
    try:
        asyncio.run(verify(report, args.live))
        report["passed"] = True
    finally:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2))
        print(f"passed={report['passed']} calls={len(report['calls'])} report={args.report}")
