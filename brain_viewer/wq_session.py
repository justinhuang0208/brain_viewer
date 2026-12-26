import datetime
import json
import os
import pickle
import re
from typing import Optional, Tuple
from urllib.parse import urljoin, urlsplit

import requests
from .job_files import atomic_text

from .paths import HOME
DEFAULT_CREDENTIALS_PATH = os.path.join(HOME, "credentials.json")
SESSION_FILE = os.path.join(HOME, "session.pkl")
LOGIN_TIME_FILE = os.path.join(HOME, "login_time.pkl")
PENDING_SESSION_FILE = os.path.join(HOME, "pending_session.pkl")
PENDING_PERSONA_FILE = os.path.join(HOME, "pending_persona.json")
BRAIN_API_BASE = "https://api.worldquantbrain.com"


def _brain_url(url):
    parts = urlsplit(url)
    if (parts.scheme != "https" or parts.netloc.lower() not in
            ("api.worldquantbrain.com", "api.worldquantbrain.com:443")):
        raise requests.exceptions.InvalidURL("Blocked non-BRAIN request destination")
    return parts


def simulation_url(url):
    parts = _brain_url(url)
    if (parts.query or parts.fragment or
            not re.fullmatch(r"/simulations/[A-Za-z0-9_-]+/?", parts.path)):
        raise requests.exceptions.InvalidURL("Invalid BRAIN simulation URL")
    return BRAIN_API_BASE + parts.path.rstrip("/")


def alpha_url(alpha_id):
    if not isinstance(alpha_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", alpha_id):
        raise requests.exceptions.InvalidURL("Invalid BRAIN alpha ID")
    return f"{BRAIN_API_BASE}/alphas/{alpha_id}"


class BrainSession(requests.Session):
    def send(self, request, **kwargs):
        # Requests calls send again for each redirect, including cookie-bearing hops.
        _brain_url(request.url)
        return super().send(request, **kwargs)

    def _get_result(self, url):
        response = self.get(url, timeout=30, allow_redirects=False)
        if 300 <= response.status_code < 400:
            raise requests.exceptions.InvalidURL("Blocked BRAIN result redirect")
        return response


def _safe_json(response: requests.Response) -> dict:
    if not response.text:
        return {}
    try:
        body = response.json()
        return body if isinstance(body, dict) else {}
    except ValueError:
        return {}


def _detail_from_response(response: requests.Response, body: Optional[dict] = None) -> str:
    payload = body if body is not None else _safe_json(response)
    return payload.get("detail", f"HTTP {response.status_code}")


def build_session_from_credentials(credentials_path: str = DEFAULT_CREDENTIALS_PATH) -> requests.Session:
    with open(credentials_path, "r") as fh:
        creds = json.load(fh)
    session = BrainSession()
    session.auth = (creds["email"], creds["password"])
    return session


def extract_persona_url(response: requests.Response, body: Optional[dict] = None) -> Optional[str]:
    payload = body if body is not None else _safe_json(response)
    if response.status_code == 401 and (response.headers.get("WWW-Authenticate") or "").lower() == "persona":
        location = response.headers.get("Location")
        if location:
            return urljoin(response.url, location)
    inquiry = payload.get("inquiry")
    if inquiry:
        return f"{response.url}/persona?inquiry={inquiry}"
    return None


def _timing_file(login_time_file):
    return os.path.join(os.path.dirname(login_time_file), ".brain_cli", "auth_timing.json")


def _save_timing(session, login_time, path):
    # This is an estimate. The server can revoke a session before cookie expiry.
    expires = [cookie.expires for cookie in session.cookies if cookie.expires is not None]
    if expires:
        with atomic_text(path) as fh:
            json.dump(dict(saved_at=login_time.isoformat(), expires=min(expires)), fh)


def auth_timing(login_time, path=None):
    info = dict(last_refreshed_at=login_time.isoformat() if login_time else None,
                expires_at=None, remaining_seconds=None, expiry_source=None)
    if login_time:
        try:
            with open(path or _timing_file(LOGIN_TIME_FILE), encoding="utf-8") as fh:
                timing = json.load(fh)
            if timing["saved_at"] == login_time.isoformat():
                expires = datetime.datetime.fromtimestamp(timing["expires"], datetime.timezone.utc)
                remaining = (expires - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
                info.update(expires_at=expires.isoformat(), remaining_seconds=max(0, int(remaining)),
                            expiry_source="earliest_cookie_estimate")
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            pass
    return info


def save_login_cookies(session: requests.Session,
                       session_file: str = SESSION_FILE,
                       login_time_file: str = LOGIN_TIME_FILE) -> bool:
    if not session.cookies:
        return False
    login_time = datetime.datetime.now()
    try:
        with atomic_text(session_file) as cookies, atomic_text(login_time_file) as timestamp:
            pickle.dump(requests.utils.dict_from_cookiejar(session.cookies), cookies.buffer)
            pickle.dump(login_time, timestamp.buffer)
    except OSError:
        return False
    try:
        _save_timing(session, login_time, _timing_file(login_time_file))
    except OSError:
        pass
    clear_pending_persona_state()
    return True


def save_pending_persona_session(session: requests.Session, persona_url: str,
                                 pending_session_file: str = PENDING_SESSION_FILE,
                                 pending_persona_file: str = PENDING_PERSONA_FILE) -> bool:
    # A Persona challenge may precede the first cookie. Credentials and the
    # inquiry URL are enough to retry it, but only saved login cookies grant access.
    try:
        with atomic_text(pending_persona_file) as metadata, atomic_text(pending_session_file) as cookies:
            pickle.dump(requests.utils.dict_from_cookiejar(session.cookies), cookies.buffer)
            json.dump({
                "persona_url": persona_url,
                "created_at": datetime.datetime.now().isoformat(),
            }, metadata)
    except OSError:
        return False
    return True


class _CookieReader(pickle.Unpickler):
    """Saved cookies are plain string pairs and never need Python globals."""
    def find_class(self, module, name):
        raise pickle.UnpicklingError("Unexpected object in session cookies.")


def _read_cookies(path):
    with open(path, "rb") as fh:
        data = _CookieReader(fh).load()
    if not isinstance(data, dict) or not all(
        isinstance(name, str) and name and isinstance(value, str) for name, value in data.items()
    ):
        raise ValueError("Invalid saved cookies.")
    return data


def load_pending_persona_session(credentials_path: str = DEFAULT_CREDENTIALS_PATH,
                                 pending_session_file: str = PENDING_SESSION_FILE,
                                 pending_persona_file: str = PENDING_PERSONA_FILE) -> Tuple[Optional[requests.Session], Optional[str]]:
    if not (os.path.exists(pending_session_file) and os.path.exists(pending_persona_file)):
        return None, None
    try:
        session = build_session_from_credentials(credentials_path)
        session.cookies.update(_read_cookies(pending_session_file))
        with open(pending_persona_file, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        session.persona_created_at = data.get("created_at")
        return session, data.get("persona_url")
    except Exception:
        clear_pending_persona_state(pending_session_file, pending_persona_file)
        return None, None


def load_login_cookies(session: requests.Session,
                       session_file: str = SESSION_FILE,
                       login_time_file: str = LOGIN_TIME_FILE) -> Tuple[bool, Optional[datetime.datetime]]:
    login_time = None
    try:
        cookie_data = _read_cookies(session_file)
        if not cookie_data:
            return False, None
        if os.path.exists(login_time_file):
            with open(login_time_file, "rb") as fh:
                login_time = pickle.load(fh)
            if not isinstance(login_time, datetime.datetime) or login_time.tzinfo is not None:
                return False, None
    except (OSError, EOFError, pickle.UnpicklingError, ValueError, TypeError,
            AttributeError, ImportError, IndexError, OverflowError):
        return False, None
    session.cookies.update(cookie_data)
    return True, login_time


def clear_login_state(session_file: str = SESSION_FILE,
                      login_time_file: str = LOGIN_TIME_FILE):
    for path in (session_file, login_time_file):
        if os.path.exists(path):
            os.remove(path)
    clear_pending_persona_state()


def clear_pending_persona_state(pending_session_file: str = PENDING_SESSION_FILE,
                                pending_persona_file: str = PENDING_PERSONA_FILE):
    for path in (pending_session_file, pending_persona_file):
        if os.path.exists(path):
            os.remove(path)


def load_persisted_session(credentials_path: str = DEFAULT_CREDENTIALS_PATH,
                           session_file: str = SESSION_FILE,
                           login_time_file: str = LOGIN_TIME_FILE) -> Optional[requests.Session]:
    try:
        session = build_session_from_credentials(credentials_path)
    except Exception:
        return None
    loaded, session.login_time = load_login_cookies(session, session_file=session_file, login_time_file=login_time_file)
    return session if loaded else None


def authenticate_with_brain(session: requests.Session,
                            timeout: int = 15) -> Tuple[Optional[requests.Session], Optional[str], Optional[str]]:
    response = session.post(f"{BRAIN_API_BASE}/authentication", timeout=timeout)
    body = _safe_json(response)
    if response.status_code in (200, 201) and "user" in body:
        if not save_login_cookies(session):
            return None, "error", "Session cookies were not saved."
        return session, None, None
    persona_url = extract_persona_url(response, body)
    if persona_url:
        if not save_pending_persona_session(session, persona_url):
            return None, "error", "Pending Persona verification could not be saved."
        return session, "persona", persona_url
    return None, "error", f"Login failed: {_detail_from_response(response, body)}"


def get_session_for_request(credentials_path: str = DEFAULT_CREDENTIALS_PATH) -> Tuple[Optional[requests.Session], Optional[str], Optional[str]]:
    persisted = load_persisted_session(credentials_path)
    if persisted is not None:
        return persisted, None, None
    session = build_session_from_credentials(credentials_path)
    return authenticate_with_brain(session)
