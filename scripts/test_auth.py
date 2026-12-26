from contextlib import chdir, redirect_stderr, redirect_stdout
import datetime
import io
import json
from pathlib import Path
import pickle
import sys
import tempfile
import unittest
from unittest.mock import patch

import requests

from brain_viewer import brain_cli
from brain_viewer import cli_services as svc
from brain_viewer import wq_session as wq


class Authentication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            from brain_viewer import brain_mcp
        cls.mcp = brain_mcp

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.credentials = self.root / "credentials.json"
        self.credentials.write_text('{"email":"offline","password":"fixture"}')
        # These functions bind the project's credential and state paths at import.
        for fn in (wq.build_session_from_credentials, wq.load_persisted_session,
                   wq.load_login_cookies, wq.save_login_cookies, wq.load_pending_persona_session,
                   wq.save_pending_persona_session, wq.clear_pending_persona_state):
            paths = tuple(self.root / Path(p).name for p in fn.__defaults__)
            self.enterContext(patch.object(fn, "__defaults__", paths))
        self.enterContext(patch.object(wq, "LOGIN_TIME_FILE", self.root / "login_time.pkl"))
        self.send = self.enterContext(patch.object(requests.Session, "send", autospec=True,
                                                   side_effect=AssertionError("Unexpected HTTP request")))

    def cli(self, command, *flags):
        out, err = io.StringIO(), io.StringIO()
        argv = ["brain_cli.py", "auth", command, "--credentials", str(self.credentials), *flags]
        with patch.object(sys, "argv", argv), patch.object(brain_cli, "_JSON_MODE", False), \
                redirect_stdout(out), redirect_stderr(err):
            try:
                brain_cli.main()
            except SystemExit as exc:
                return exc.code, out.getvalue(), err.getvalue()
        return 0, out.getvalue(), err.getvalue()

    def test_corrupt_saved_session_requires_login_without_http(self):
        cookies = pickle.dumps({"login": "fixture"})
        timestamp = pickle.dumps(datetime.datetime.now())
        for cookie_data, time_data in [(b"", timestamp), (cookies[:-2], timestamp),
                                       (pickle.dumps([]), timestamp), (cookies, b""),
                                       (cookies, pickle.dumps("bad date"))]:
            with self.subTest(cookie_data=cookie_data, time_data=time_data):
                (self.root / "session.pkl").write_bytes(cookie_data)
                (self.root / "login_time.pkl").write_bytes(time_data)
                info = svc.auth_login_status(self.credentials)
                self.assertEqual(info["status"], "not_logged_in")
                self.assertEqual(info["next_action"], "start")
        self.send.assert_not_called()

    def test_interrupted_cookie_write_keeps_previous_session(self):
        session = wq.BrainSession()
        session.cookies.set("login", "original")
        self.assertTrue(wq.save_login_cookies(session))
        session.cookies.set("login", "replacement")
        with patch.object(pickle, "dump", side_effect=OSError("disk full")):
            self.assertFalse(wq.save_login_cookies(session))
        self.assertEqual(wq.load_persisted_session().cookies["login"], "original")

    def test_cookie_free_persona_resumes_from_disk_and_completes(self):
        url = wq.BRAIN_API_BASE + "/authentication/persona?inquiry=fixture"

        def respond(session, request, **kwargs):
            response = requests.Response()
            response.url = request.url
            response._content = b"{}"
            response.status_code = 200
            if request.url == wq.BRAIN_API_BASE + "/authentication":
                response.status_code = 401
                response.headers.update({"WWW-Authenticate": "Persona", "Location": url})
            elif request.url == url:
                self.assertEqual(session.auth, ("offline", "fixture"))
                session.cookies.set("login", "verified")
            else:
                self.assertEqual(request.method, "OPTIONS")
                self.assertEqual(session.cookies["login"], "verified")
            return response

        self.send.side_effect = respond
        with patch.object(self.mcp, "auth_status",
                          side_effect=lambda: {"data": svc.auth_login_status(self.credentials)}):
            pending = self.mcp.auth_login()
            self.assertEqual(pending["next_action"], "complete")
            code, text, _ = self.cli("login-status", "--json")
            self.assertEqual(code, 0)
            result = json.loads(text)
            self.assertTrue(result["ok"])
            self.assertEqual(result["data"]["status"], "persona_pending")
            self.assertEqual(result["data"]["persona_url"], url)
            self.assertEqual(self.mcp.auth_login(action="complete")["status"], "logged_in")
        self.assertEqual(wq.load_pending_persona_session(), (None, None))

    def test_mcp_requires_cookies_after_successful_verification(self):
        session = wq.BrainSession()
        response = requests.Response()
        response.status_code = 200
        self.send.side_effect = None
        self.send.return_value = response
        with patch.object(self.mcp, "auth_status", return_value={"data": {"status": "persona_pending"}}), \
                patch.object(wq, "load_pending_persona_session",
                             return_value=(session, wq.BRAIN_API_BASE + "/authentication/persona")):
            with self.assertRaisesRegex(ValueError, "cookies"):
                self.mcp.auth_login(action="complete")

    def test_mcp_does_not_offer_completion_if_pending_save_failed(self):
        response = requests.Response()
        response.status_code = 401
        response.url = wq.BRAIN_API_BASE + "/authentication"
        response._content = b"{}"
        response.headers.update({"WWW-Authenticate": "Persona", "Location": "/authentication/persona"})
        self.send.side_effect = None
        self.send.return_value = response
        with patch.object(self.mcp, "auth_status", return_value={"data": {"status": "not_logged_in"}}), \
                patch.object(wq, "save_pending_persona_session", return_value=False):
            with self.assertRaisesRegex(ValueError, "Persona"):
                self.mcp.auth_login()

    def test_cli_failed_login_exits_nonzero_but_passive_status_succeeds(self):
        self.credentials.unlink()
        for command in ("login", "persona-complete"):
            with self.subTest(command=command, mode="json"):
                code, text, _ = self.cli(command, "--json")
                self.assertEqual(code, 1)
                result = json.loads(text)
                self.assertFalse(result["ok"])
                self.assertEqual(result["status"], "error")
                self.assertIn("Credentials file not found", result["errors"][0]["message"])
            with self.subTest(command=command, mode="text"):
                code, _, err = self.cli(command)
                self.assertEqual(code, 1)
                self.assertIn("Credentials file not found", err)
        code, text, _ = self.cli("login-status", "--json")
        self.assertEqual(code, 0)
        result = json.loads(text)
        self.assertTrue(result["ok"])
        self.assertEqual(result["data"]["status"], "not_logged_in")
