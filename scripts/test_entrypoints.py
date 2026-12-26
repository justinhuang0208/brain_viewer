from contextlib import nullcontext
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from brain_viewer import brain_cli
from brain_viewer.alpha_registry import get_registry
from scripts import verify_mcp


class EvolutionCLI(unittest.TestCase):
    def test_auto_run_only_overrides_explicit_settings(self):
        parser = brain_cli.build_parser()
        command = ["evolution", "auto-run", "--template", "rank({field})", "--pool", "field=close"]
        for options, expected in [([], {}), (["--delay", "0", "--region", "ASI"], {"delay": 0, "region": "ASI"})]:
            with self.subTest(options=options), patch.object(brain_cli.svc, "evolution_auto_run") as run, \
                    patch.object(brain_cli, "_out"):
                args = parser.parse_args(command + options)
                args.credentials = "fixture.json"
                args.json = True
                brain_cli.cmd_evolution(args)
                self.assertEqual(run.call_args.kwargs["sim_params"], expected)


class VerificationWorkspace(unittest.IsolatedAsyncioTestCase):
    async def test_disposable_servers_isolate_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "fixture"
            root.mkdir()
            external = str(Path(tmp) / "external.sqlite")
            with patch.dict(os.environ, BRAIN_ALPHA_REGISTRY_PATH=external), \
                    patch.object(verify_mcp, "stdio_client", return_value=nullcontext((None, None))) as launch, \
                    patch.object(verify_mcp, "ClientSession", return_value=nullcontext(AsyncMock())):
                for live_cache in (False, True):
                    with self.subTest(live_cache=live_cache):
                        async with verify_mcp.connect(root, live_cache=live_cache):
                            env = launch.call_args.args[0].env
                            with patch.dict(os.environ, BRAIN_ALPHA_REGISTRY_PATH=env["BRAIN_ALPHA_REGISTRY_PATH"]):
                                get_registry().record_queued("rank(close)", job_id="fixture")
                            self.assertFalse(Path(external).exists())
                            self.assertTrue((root / ".brain_cli/alphas.sqlite").is_file())
                async with verify_mcp.connect(verify_mcp.ROOT):
                    self.assertEqual(launch.call_args.args[0].env["BRAIN_ALPHA_REGISTRY_PATH"], external)
