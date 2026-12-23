"""HTTP fixtures installed as sitecustomize only in verify_mcp's disposable project."""
import json
from urllib.parse import urlsplit
from uuid import uuid4

import requests


def fixture_send(session, request, **kwargs):
    url = urlsplit(request.url)
    path = url.path
    response = requests.Response()
    response.url = request.url
    response.request = request
    response.status_code = 200
    if url.hostname == "api.telegram.org":
        method = path.split("/")[-1]
        payload = {"ok": True, "result": {"message_id": 123}}
        if method == "getUpdates":
            payload["result"] = [{"update_id": 7, "message": {"chat": {"id": 42, "type": "private"}}}]
    elif url.hostname != "api.worldquantbrain.com":
        raise requests.ConnectionError("Unexpected host in offline fixture")
    elif path == "/authentication":
        response.status_code = 401
        response.headers.update({"WWW-Authenticate": "persona", "Location": "/authentication/persona?inquiry="+uuid4().hex})
        session.cookies.set("pending", "fixture")
        payload = {}
    elif path == "/authentication/persona":
        assert session.cookies.get("pending") == "fixture"
        session.cookies.set("logged_in", "fixture")
        payload = {"user": "fixture"}
    elif session.cookies.get("logged_in") != "fixture":
        response.status_code = 401
        payload = {"detail": "Use the saved fixture session"}
    elif path == "/simulations" and request.method == "OPTIONS":
        payload = {"actions": {"POST": {"settings": {"children": {}}}}}
    elif path == "/users/self/alphas" and request.method == "GET":
        payload = {"count": 2, "results": [{"id": name, "status": "ACTIVE"}
                                            for name in ("Example1", "Example2")]}
    elif path == "/operators":
        payload = [{"name": "rank", "category": "Cross Sectional", "definition": "rank(x)"}]
    elif path == "/data-fields":
        payload = {"count": 1, "results": [{"id": "close", "description": "Close price", "type": "MATRIX"}]}
    elif path == "/simulations" and request.method == "POST":
        response.status_code = 201
        response.headers["Location"] = "/simulations/fixture"
        payload = {}
    elif path == "/simulations/fixture":
        payload = {"status": "COMPLETE", "alpha": "Example1"}
    elif path.endswith("/recordsets/pnl"):
        payload = {"schema": {"properties": [{"name": "date"}, {"name": "pnl"}]},
                   "records": [["2026-01-01", 1], ["2026-01-02", 3], ["2026-01-03", 6]]}
    elif path == "/alphas/Example1":
        payload = {"id": "Example1", "is": {"sharpe": 1.8, "fitness": 1.2, "turnover": 0.1, "checks": []}}
    else:
        raise requests.ConnectionError("Unsupported offline route: " + path)
    response._content = json.dumps(payload).encode()
    return response


requests.Session.send = fixture_send
