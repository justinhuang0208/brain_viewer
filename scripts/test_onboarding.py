"""Exercise CLI setup in disposable homes with no live traffic."""
import io
import json
import os
import pickle
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from unittest.mock import AsyncMock, patch

import requests

from brain_viewer import onboarding as setup

ROOT = Path(__file__).resolve().parents[1]


class Onboarding(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.home = self.root / "private home"
        self.enterContext(patch.dict(os.environ, BRAIN_VIEWER_HOME=str(self.home)))
        for key in ("BRAIN_ALPHA_REGISTRY_PATH", "BRAIN_MCP_WORKSPACE"):
            os.environ.pop(key, None)
        self.probe = self.enterContext(patch.object(setup, "mcp_probe", AsyncMock(return_value=42)))
        self.send = self.enterContext(patch.object(requests.Session, "send", autospec=True,
                                                   side_effect=AssertionError("Unexpected network call")))

    def cli(self, command, *args, ok=True):
        output = io.StringIO()
        with redirect_stdout(output):
            try:
                setup.run(command, [*args, "--json"])
            except SystemExit as exc:
                self.assertEqual(exc.code, 1)
                self.assertFalse(ok)
            else:
                self.assertTrue(ok, output.getvalue())
        self.assertNotIn("PRIVATE_FIXTURE", output.getvalue())
        obj = json.loads(output.getvalue())
        self.assertIs(obj["ok"], ok)
        return obj

    def session(self):
        self.home.mkdir(exist_ok=True)
        (self.home / "session.pkl").write_bytes(pickle.dumps({"token": "PRIVATE_FIXTURE"}))

    def test_read_only_before_initialization(self):
        report = self.cli("doctor")
        self.assertEqual(report["data"]["home"], "missing")
        self.assertEqual(report["data"]["api"], "not_checked")
        self.assertFalse(self.home.exists())
        self.send.assert_not_called()

    def test_repeatable_offline(self):
        self.cli("init", "--offline")
        self.assertEqual(self.home.stat().st_mode & 0o777, 0o700)
        self.assertTrue(all((self.home / d).is_dir() for d in setup.DIRS))
        self.session()
        (self.home / "credentials.json").write_text('{"email":"me","password":"PRIVATE_FIXTURE"}')
        (self.home / "operators/operators.json").write_text('[{"name":"example"}]')
        (self.home / "datasets/toy_fields_formatted.csv").write_text("Field\\nx\\n")
        before = {p: p.read_bytes() for p in self.home.rglob("*") if p.is_file()}
        self.cli("init")
        self.cli("init", "--refresh")
        report = self.cli("doctor")["data"]
        self.assertEqual(report["session"], "saved_unverified")
        self.assertEqual(report["datasets"], "legacy_csv")
        self.assertEqual(report["operators"], "ready")
        self.assertEqual(before, {p: p.read_bytes() for p in self.home.rglob("*") if p.is_file()})
        self.send.assert_not_called()

    def test_fail_closed(self):
        self.cli("init", "--login", "--offline", ok=False)
        self.cli("init", "--refresh", "--dataset-id", " ", ok=False)
        self.cli("init", "--password", "PRIVATE_FIXTURE", ok=False)
        self.assertFalse(self.home.exists())
        self.cli("init", "--login", ok=False)
        self.cli("init", "--refresh", ok=False)
        self.cli("doctor", "--live", ok=False)
        self.send.assert_not_called()

    def test_unsafe_paths(self):
        self.home.mkdir()
        (self.home / "data").symlink_to(self.root)
        self.cli("init", ok=False)
        self.assertFalse((self.root / "alpha_details").exists())
        with patch.dict(os.environ, BRAIN_VIEWER_HOME="relative"):
            self.cli("doctor", ok=False)

    def test_invalid_files_and_no_mutation(self):
        self.cli("init")
        for name in ("credentials.json", "datasets/datasets.sqlite", "operators/operators.json"):
            (self.home / name).write_text("PRIVATE_FIXTURE")
        self.assertGreaterEqual(len(self.cli("doctor", ok=False)["errors"]), 3)
        self.cli("init", "--login", ok=False)
        self.assertEqual((self.home / "credentials.json").read_text(), "PRIVATE_FIXTURE")
        self.assertEqual(len(list((self.home / "datasets").iterdir())), 1)
        self.send.assert_not_called()

    def test_external_database_and_workspace(self):
        db = self.root / "registry.sqlite"
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("CREATE TABLE alphas(alpha_hash TEXT)")
        with patch.dict(os.environ, BRAIN_ALPHA_REGISTRY_PATH=str(db)):
            self.assertEqual(self.cli("doctor")["data"]["registry"], "empty")
            Path(str(db) + "-wal").touch()
            self.assertEqual(self.cli("doctor")["data"]["registry"], "busy")
        with patch.dict(os.environ, BRAIN_MCP_WORKSPACE=str(self.home)):
            self.cli("doctor", ok=False)
        self.probe.side_effect = TimeoutError("PRIVATE_FIXTURE")
        self.cli("doctor", ok=False)

    def test_live_probe_scope_and_redaction(self):
        self.session()
        for code, state in ((200, "accessible"), (401, "expired"), (403, "denied"),
                            (429, "rate_limited"), (302, "unexpected_response")):
            response = requests.Response()
            response.status_code = code
            response._content = b'{"actions":{"POST":{}},"detail":"PRIVATE_FIXTURE"}'
            self.send.side_effect = None
            self.send.return_value = response
            self.assertEqual(self.cli("doctor", "--live", ok=code == 200)["data"]["api"], state)
            _, request = self.send.call_args.args
            self.assertEqual((request.method, request.url), ("OPTIONS", "https://api.worldquantbrain.com/simulations"))
            self.assertNotIn("Authorization", request.headers)
            self.assertFalse(self.send.call_args.kwargs["allow_redirects"])
        self.assertEqual(self.send.call_count, 5)
        self.send.side_effect = requests.Timeout("PRIVATE_FIXTURE")
        self.cli("doctor", "--live", ok=False)
        self.assertTrue((self.home / "session.pkl").exists())

    def test_live_and_seed_use_environment_without_netrc(self):
        self.session()
        proxy = "http://proxy.invalid:8080"
        ca = str(self.root / "PRIVATE_FIXTURE.pem")
        env = {"HTTPS_PROXY": proxy, "https_proxy": proxy, "NO_PROXY": "", "no_proxy": "",
               "REQUESTS_CA_BUNDLE": ca, "CURL_CA_BUNDLE": "unused.pem"}
        options, ops, fields = requests.Response(), requests.Response(), requests.Response()
        for response in (options, ops, fields):
            response.status_code = 200
        options._content = b'{"actions":{"POST":{}}}'
        ops._content = b'[{"name":"example"}]'
        fields._content = b'{"count":1,"results":[{"id":"toy","type":"MATRIX"}]}'
        self.send.side_effect = [options, ops, fields]
        with patch.dict(os.environ, env), patch("requests.sessions.get_netrc_auth",
                                                return_value=("me", "PRIVATE_FIXTURE")) as netrc:
            self.assertEqual(self.cli("doctor", "--live")["data"]["api"], "accessible")
            self.cli("init", "--refresh", "--dataset-id", "toy")
            netrc.assert_not_called()
        self.assertEqual(self.send.call_count, 3)
        for call in self.send.call_args_list:
            _, request = call.args
            self.assertIn("token=PRIVATE_FIXTURE", request.headers["Cookie"])
            self.assertNotIn("Authorization", request.headers)
            self.assertEqual(call.kwargs["proxies"]["https"], proxy)
            self.assertEqual(call.kwargs["verify"], ca)
            self.assertFalse(call.kwargs["allow_redirects"])

    def test_no_proxy_and_ca_fallback(self):
        self.session()
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"actions":{"POST":{}}}'
        self.send.side_effect = None
        self.send.return_value = response
        env = {"HTTPS_PROXY": "http://proxy.invalid:8080", "NO_PROXY": "api.worldquantbrain.com",
               "no_proxy": "api.worldquantbrain.com", "REQUESTS_CA_BUNDLE": "",
               "CURL_CA_BUNDLE": "example.pem"}
        with patch.dict(os.environ, env):
            self.cli("doctor", "--live")
            self.assertFalse(self.send.call_args.kwargs["proxies"])
            self.assertEqual(self.send.call_args.kwargs["verify"], "example.pem")
            os.environ["CURL_CA_BUNDLE"] = ""
            self.cli("doctor", "--live")
            self.assertIs(self.send.call_args.kwargs["verify"], True)

    def test_transport_errors_do_not_leak_details_or_change_state(self):
        self.session()
        cookies = (self.home / "session.pkl").read_bytes()
        for exc, state in ((requests.exceptions.SSLError, "tls_error"),
                           (requests.exceptions.ProxyError, "proxy_error"),
                           (requests.ConnectTimeout, "timeout"),
                           (requests.ConnectionError, "network_error")):
            with self.subTest(state=state):
                self.send.side_effect = exc("https://user:PRIVATE_FIXTURE@proxy.invalid")
                report = self.cli("doctor", "--live", ok=False)
                self.assertEqual(report["data"]["api"], state)
                seed = self.cli("init", "--refresh", ok=False)
                self.assertIn(state, seed["errors"][0]["message"])
        self.assertEqual((self.home / "session.pkl").read_bytes(), cookies)
        self.assertFalse((self.home / "operators/operators.json").exists())
        self.assertFalse((self.home / "datasets/datasets.sqlite").exists())

    def test_bad_ca_bundle_never_disables_verification(self):
        self.session()
        with patch.dict(os.environ, REQUESTS_CA_BUNDLE=str(self.root / "PRIVATE_FIXTURE.pem")):
            self.send.side_effect = OSError("invalid CA path PRIVATE_FIXTURE")
            self.assertEqual(self.cli("doctor", "--live", ok=False)["data"]["api"], "ca_bundle_error")
            self.assertIn("ca_bundle_error", self.cli("init", "--refresh", ok=False)["errors"][0]["message"])
        self.assertEqual(self.send.call_count, 2)

    def test_corrupt_cookie_data(self):
        self.session()
        (self.home / "session.pkl").write_bytes(pickle.dumps(Path("PRIVATE_FIXTURE")))
        self.cli("doctor", "--live", ok=False)
        self.send.assert_not_called()

    def test_denied_seed_never_publishes_partial_files(self):
        self.cli("init")
        self.session()
        ops, denied = requests.Response(), requests.Response()
        ops.status_code, ops._content = 200, b'[{"name":"toy"}]'
        denied.status_code, denied._content = 401, b"PRIVATE_FIXTURE"
        self.send.side_effect = [ops, denied]
        self.cli("init", "--refresh", "--dataset-id", "toy", ok=False)
        self.assertEqual(self.send.call_count, 2)
        self.assertFalse((self.home / "operators/operators.json").exists())
        self.assertFalse((self.home / "datasets/datasets.sqlite").exists())

    def test_guided_flow_offline_and_password_prompt(self):
        with patch.object(sys.stdin, "isatty", return_value=True), \
                patch.object(sys.stdout, "isatty", return_value=True), \
                patch.object(sys.stderr, "isatty", return_value=True), \
                patch("builtins.input", return_value="n"):
            setup.run("init", [])
        self.send.assert_not_called()
        with patch("builtins.input", side_effect=["y", "me"]), \
                patch.object(setup.getpass, "getpass", return_value="PRIVATE_FIXTURE"), \
                patch("brain_viewer.cli_services.auth_complete_from_credentials",
                      return_value={"status":"logged_in"}):
            setup.login(self.home, True)
        self.assertEqual((self.home / "credentials.json").stat().st_mode & 0o777, 0o600)

    def test_mock_sign_in_seeding_and_real_stdio(self):
        # Permit only the fixed fixture routes. Never contact BRAIN or Telegram.
        fixture = self.root / "transport"
        fixture.mkdir()
        lib = (ROOT / "scripts/mcp_fixture_http.py").read_text()
        (fixture / "sitecustomize.py").write_text(lib + """
_original = requests.Session.send
def guarded(self, request, **kwargs):
    if request.method == 'POST' and not urlsplit(request.url).path.startswith('/authentication'):
        raise RuntimeError('Unexpected write')
    return _original(self, request, **kwargs)
requests.Session.send = guarded
""")
        env = dict(os.environ, PYTHONPATH=str(fixture), HTTPS_PROXY="http://127.0.0.1:1", NO_PROXY="")
        def invoke(*args, rc=0):
            proc = subprocess.run([sys.executable, str(ROOT / "brain_cli.py"), "--json", *args],
                                  env=env, capture_output=True, text=True, timeout=50)
            self.assertNotIn("PRIVATE_FIXTURE", proc.stdout + proc.stderr)
            self.assertNotIn("inquiry=", proc.stdout + proc.stderr)
            self.assertEqual(proc.returncode, rc, proc.stdout + proc.stderr)
            return json.loads(proc.stdout)
        invoke("init", "--offline")
        (self.home / "credentials.json").write_text('{"email":"me","password":"PRIVATE_FIXTURE"}')
        invoke("init", "--login", rc=1)
        self.assertTrue((self.home / "pending_persona.json").exists())
        invoke("auth", "login")
        invoke("init", "--refresh", "--dataset-id", "toy", "--universe", "TOP3000")
        data = invoke("doctor", "--live")["data"]
        self.assertEqual((data["api"], data["mcp_tools"]), ("accessible", 42))
        self.assertEqual((data["datasets"], data["operators"]), ("ready", "ready"))
        self.assertFalse((self.home / ".brain_cli/worker.json").exists())
