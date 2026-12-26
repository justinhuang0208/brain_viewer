"""Launch the built wheel via uvx outside the repository with fixture data only."""
import asyncio
import json
import os
from pathlib import Path
import subprocess
import tempfile

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def main():
    wheel, = (Path(__file__).resolve().parents[1] / "dist").glob("*.whl")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        old = root / "old"
        (old / "operators").mkdir(parents=True)
        (old / "operators/operators.json").write_text('[{"name": "fixture_op"}]')
        home = root / "private"
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("BRAIN_", "TELEGRAM_", "PYTHONPATH"))}
        env.update(BRAIN_VIEWER_HOME=str(home), OPENBLAS_NUM_THREADS="1")
        args = ["--from", str(wheel)]
        cli = ["uvx", *args, "brain-viewer"]
        fresh = root / "fresh"
        isolated = dict(env, BRAIN_VIEWER_HOME=str(fresh))
        for command in (["init", "--offline"], ["doctor"]):
            output = subprocess.check_output([*cli, *command, "--json"], cwd=root, env=isolated, timeout=90)
            result = json.loads(output)
            assert result["ok"], result
        assert result["data"]["api"] == "not_checked" and result["data"]["mcp_tools"] == 42
        assert not (fresh / "credentials.json").exists()
        print("uvx init and doctor verified offline")
        subprocess.run([*cli, "migrate", "--from", str(old)], cwd=root, env=env, check=True)
        out = subprocess.check_output([*cli, "simulate", "validate-params", "--code", "rank(volume)",
                                       "--json"], cwd=root, env=env)
        assert json.loads(out)["data"]["valid"]
        # A fresh tool environment must see the same home.
        env["UV_TOOL_DIR"] = str(root / "new-tools")
        params = StdioServerParameters(command="uvx", args=["--isolated", *args, "brain-viewer-mcp"],
                                       cwd=root, env=env)
        async with stdio_client(params) as streams, ClientSession(*streams) as client:
            await client.initialize()
            tools = (await client.list_tools()).tools
            assert len(tools) == 42
            result = await client.call_tool("operators_show", {"name": "fixture_op"})
            assert not result.isError and result.structuredContent["data"]["name"] == "fixture_op"
            assert (await client.call_tool("auth_status", {})).structuredContent["data"]["status"] == "not_logged_in"
        print("uvx CLI, migration, stdio, 42 tools and local cache verified")


if __name__ == "__main__":
    asyncio.run(main())
