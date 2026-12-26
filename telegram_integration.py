from __future__ import annotations

import datetime as _dt
import fcntl
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests
from job_files import atomic_text
from dotenv import load_dotenv, set_key

from wq_session import (
    BRAIN_API_BASE,
    authenticate_with_brain,
    build_session_from_credentials,
    extract_persona_url,
    load_login_cookies,
    load_pending_persona_session,
    load_persisted_session,
    save_login_cookies,
    save_pending_persona_session,
)

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(SCRIPT_DIR, ".brain_cli", "telegram")
OFFSET_FILE = os.path.join(STATE_DIR, "offset.txt")
NOTIFICATION_STATE_FILE = os.path.join(STATE_DIR, "notification_state.json")
DEFAULT_POLL_TIMEOUT = 60
UPDATE_ATTEMPTS = 3
POLL_FAILURE_LIMIT = 3
DEFAULT_NOTIFICATION_COOLDOWN = 600
PERSONA_CALLBACK_DATA = "persona_complete"
TELEGRAM_COMMANDS = (
    {"command": "refresh", "description": "重新整理 WQ session"},
    {"command": "status", "description": "查詢 session 與 job 狀態"},
    {"command": "progress", "description": "查詢 simulation job 進度"},
    {"command": "help", "description": "顯示指令說明"},
)


class TelegramConfigError(RuntimeError):
    pass


class TelegramConflictError(RuntimeError):
    pass


def _ensure_state_dir():
    os.makedirs(STATE_DIR, exist_ok=True)


def _read_json_file(path: str, default: Dict[str, Any]) -> Dict[str, Any]:
    if not os.path.exists(path):
        return dict(default)
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    return data if isinstance(data, dict) else dict(default)


def _write_json_file(path: str, payload: Dict[str, Any]):
    _ensure_state_dir()
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)


def _load_config() -> Tuple[str, str]:
    load_dotenv()
    token = os.getenv("TELEGRAM_BOT_API_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token:
        raise TelegramConfigError("Missing TELEGRAM_BOT_API_TOKEN (or TELEGRAM_BOT_TOKEN) in environment.")
    if not chat_id:
        raise TelegramConfigError("Missing TELEGRAM_CHAT_ID in environment.")
    return token, str(chat_id)


def _load_token() -> str:
    load_dotenv()
    token = os.getenv("TELEGRAM_BOT_API_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise TelegramConfigError("Missing TELEGRAM_BOT_API_TOKEN (or TELEGRAM_BOT_TOKEN) in environment.")
    return token


def _mask_chat_id(chat_id: Optional[str]) -> str:
    value = str(chat_id or "")
    if len(value) <= 4:
        return "****" if value else "-"
    return f"...{value[-4:]}"


def _api_request(method: str,
                 *,
                 http_method: str = "GET",
                 params: Optional[dict] = None,
                 payload: Optional[dict] = None,
                 timeout: int = 30) -> Any:
    token = _load_token()
    url = f"https://api.telegram.org/bot{token}/{method}"
    request = requests.get if http_method == "GET" else requests.post
    response = request(url, params=params, json=payload, timeout=timeout)
    if response.status_code == 409:
        raise TelegramConflictError(
            f"Telegram API {method} returned HTTP 409 Conflict; another polling client is using this bot token."
        )
    if response.status_code >= 400:
        raise RuntimeError(f"Telegram API {method} returned HTTP {response.status_code}.")
    body = response.json()
    if not body.get("ok"):
        raise RuntimeError(body.get("description", f"Telegram API {method} failed."))
    return body.get("result")


def send_telegram_message(text: str,
                          *,
                          reply_markup: Optional[dict] = None,
                          disable_web_page_preview: bool = True,
                          chat_id: Optional[str] = None) -> dict:
    _, default_chat_id = _load_config()
    payload = {
        "chat_id": chat_id or default_chat_id,
        "text": text,
        "disable_web_page_preview": disable_web_page_preview,
    }
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    return _api_request("sendMessage", http_method="POST", payload=payload)


def set_telegram_commands() -> dict:
    commands = [dict(command) for command in TELEGRAM_COMMANDS]
    _api_request("setMyCommands", http_method="POST", payload={"commands": commands})
    return {"status": "updated", "commands": commands}


def _persona_complete_markup() -> dict:
    return {
        "inline_keyboard": [[
            {"text": "我已完成驗證", "callback_data": PERSONA_CALLBACK_DATA}
        ]]
    }


def _send_persona_prompt(persona_url: str, *, reason: str = "") -> dict:
    lines = []
    if reason:
        lines.extend(["brain_viewer 需要刷新 WQ session", reason])
    lines.extend([
        "請先完成 Persona 生物辨識驗證，完成後按下方按鈕繼續：",
        persona_url,
    ])
    return send_telegram_message(
        "\n".join(lines),
        reply_markup=_persona_complete_markup(),
    )


def request_session_refresh(credentials_path: str,
                            *,
                            reason: str = "",
                            response: Optional[requests.Response] = None,
                            session: Optional[requests.Session] = None,
                            persona_url: Optional[str] = None) -> dict:
    """
    Start the same interactive refresh flow used by Telegram /refresh.

    The Persona session/url are persisted so a later Telegram callback can
    complete a flow started by a worker thread instead of only one started by
    the Telegram polling object itself.
    """
    persona_url = persona_url or (extract_persona_url(response) if response is not None else None)
    if persona_url and session is not None:
        persisted = save_pending_persona_session(session, persona_url)
        _send_persona_prompt(persona_url, reason=reason)
        if not persisted:
            logging.warning("Persona pending session was not persisted; callback must use runner memory.")
        return {
            "status": "persona_required",
            "persona_url": persona_url,
            "session": session,
            "persisted": persisted,
        }

    try:
        refresh_session = load_persisted_session(credentials_path)
        if refresh_session is None:
            refresh_session = build_session_from_credentials(credentials_path)
    except FileNotFoundError:
        message = f"找不到憑證檔案: {credentials_path}"
        send_telegram_message(message)
        return {"status": "error", "message": message}
    except Exception as exc:
        message = f"無法準備登入 session: {exc}"
        send_telegram_message(message)
        return {"status": "error", "message": message}

    try:
        authed_session, kind, detail = authenticate_with_brain(refresh_session)
    except requests.exceptions.RequestException as exc:
        message = f"刷新 session 時發生網路錯誤: {exc}"
        send_telegram_message(message)
        return {"status": "error", "message": message}

    if kind is None and authed_session is not None:
        send_telegram_message("Session 刷新成功。")
        return {"status": "logged_in"}

    if kind == "persona":
        persisted = save_pending_persona_session(refresh_session, detail)
        if not persisted:
            logging.warning("Persona pending session was not persisted; callback must use runner memory.")
        _send_persona_prompt(detail, reason=reason)
        return {
            "status": "persona_required",
            "persona_url": detail,
            "session": refresh_session,
            "persisted": persisted,
        }

    message = f"Session 刷新失敗：{detail}"
    send_telegram_message(message)
    return {"status": "error", "message": detail}


def _format_duration(delta: _dt.timedelta) -> str:
    total_seconds = max(int(delta.total_seconds()), 0)
    hours, remainder = divmod(total_seconds, 3600)
    minutes, _ = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m"
    return f"{minutes}m"


def _format_seconds(value: Any) -> str:
    try:
        total_seconds = max(int(round(float(value))), 0)
    except (TypeError, ValueError):
        return "N/A"
    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m {seconds}s"
    if minutes:
        return f"{minutes}m {seconds}s"
    return f"{seconds}s"


def _session_status(credentials_path: str) -> dict:
    try:
        session = load_persisted_session(credentials_path)
    except FileNotFoundError:
        return {"status": "error", "message": f"Credentials file not found: {credentials_path}"}
    except Exception as exc:
        return {"status": "error", "message": f"Unable to prepare session: {exc}"}

    if session is None:
        return {
            "status": "not_logged_in",
            "message": "No persisted WQ session found.",
            "login_age": None,
        }

    _, login_time = load_login_cookies(session)
    login_age = None
    if login_time is not None:
        login_age = _format_duration(_dt.datetime.now() - login_time)

    try:
        response = session.options(f"{BRAIN_API_BASE}/simulations", timeout=10)
    except requests.exceptions.RequestException as exc:
        return {
            "status": "error",
            "message": f"Failed to check session status: {exc}",
            "login_age": login_age,
        }

    if response.status_code == 200:
        return {"status": "valid", "message": "Saved session is valid.", "login_age": login_age}
    if response.status_code == 401:
        persona_url = extract_persona_url(response)
        if persona_url:
            return {
                "status": "persona_required",
                "message": "Saved session expired and Persona verification is required.",
                "persona_url": persona_url,
                "login_age": login_age,
            }
        return {"status": "expired", "message": "Saved session has expired.", "login_age": login_age}
    return {
        "status": "unknown",
        "message": f"Session check returned HTTP {response.status_code}.",
        "login_age": login_age,
    }


def build_status_message(credentials_path: str) -> str:
    import cli_services as svc

    session_info = _session_status(credentials_path)
    dataset_count = len(svc.datasets_list())
    simulate_jobs = svc.simulate_list()
    evolution_jobs = svc.evolution_list()

    def _count_status(jobs, status):
        return sum(1 for job in jobs if job.get("status") == status)

    def _simulation_quota_line():
        jobs_with_quota = [
            job for job in simulate_jobs
            if isinstance(job.get("simulation_quota"), dict)
        ]
        if not jobs_with_quota:
            return "Simulation quota: N/A"

        running = [job for job in jobs_with_quota if job.get("status") == "running"]
        candidates = running or jobs_with_quota
        candidates.sort(key=lambda job: job.get("updated_at", ""), reverse=True)
        quota = candidates[0]["simulation_quota"]

        limit = quota.get("limit")
        remaining = quota.get("remaining")
        reset_seconds = None
        reset_at = quota.get("reset_at")
        if reset_at:
            try:
                reset_dt = _dt.datetime.fromisoformat(reset_at)
                reset_seconds = max(int((reset_dt - _dt.datetime.now()).total_seconds()), 0)
            except (TypeError, ValueError):
                reset_seconds = None
        if reset_seconds is None:
            reset_seconds = quota.get("reset_seconds")
        if isinstance(reset_seconds, int):
            reset_text = _format_duration(_dt.timedelta(seconds=max(reset_seconds, 0)))
        else:
            reset_text = "N/A"

        return (
            "Simulation quota: "
            f"remaining={remaining if remaining is not None else 'N/A'} "
            f"limit={limit if limit is not None else 'N/A'} "
            f"reset_in={reset_text}"
        )

    lines = [
        "brain_viewer 狀態",
        f"Session: {session_info.get('status')}",
        f"Session detail: {session_info.get('message')}",
        f"Login age: {session_info.get('login_age') or 'N/A'}",
        f"Cached datasets: {dataset_count}",
        (
            "Simulation jobs: "
            f"pending={_count_status(simulate_jobs, 'pending')} "
            f"running={_count_status(simulate_jobs, 'running')} "
            f"done={_count_status(simulate_jobs, 'done')} "
            f"failed={_count_status(simulate_jobs, 'failed')} "
            f"stopped={_count_status(simulate_jobs, 'stopped')}"
        ),
        _simulation_quota_line(),
        (
            "Evolution jobs: "
            f"pending={_count_status(evolution_jobs, 'pending')} "
            f"running={_count_status(evolution_jobs, 'running')} "
            f"done={_count_status(evolution_jobs, 'done')} "
            f"failed={_count_status(evolution_jobs, 'failed')} "
            f"stopped={_count_status(evolution_jobs, 'stopped')}"
        ),
    ]
    if session_info.get("persona_url"):
        lines.append(f"Persona URL: {session_info['persona_url']}")
    return "\n".join(lines)


def send_status_message(credentials_path: str) -> dict:
    text = build_status_message(credentials_path)
    send_telegram_message(text)
    return {"status": "sent", "message": text}


def _short_text(value: Any, limit: int = 90) -> str:
    text = str(value or "").strip().replace("\n", " ")
    if len(text) <= limit:
        return text
    return text[:limit - 3] + "..."


def _format_progress_value(value: Any) -> str:
    if value is None:
        return "N/A"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return str(value)
    if 0 <= numeric <= 1:
        numeric *= 100
    return f"{int(round(numeric))}%"


def _format_iso_age(iso_value: Optional[str]) -> str:
    if not iso_value:
        return "N/A"
    try:
        observed = _dt.datetime.fromisoformat(iso_value)
    except (TypeError, ValueError):
        return str(iso_value)
    return f"{_format_duration(_dt.datetime.now() - observed)} ago"


def _job_counts(job: dict) -> tuple[int, int, int, int, int]:
    summary = job.get("summary") or {}
    total = summary.get("total_count", job.get("total_count"))
    if total is None:
        total = len(((job.get("params") or {}).get("params") or []))
    processed = summary.get("processed_count", job.get("processed_count", 0))
    completed = summary.get("completed_count", job.get("completed_count", 0))
    failed = summary.get("failed_count", job.get("failed_count", 0))
    recovered = summary.get("recovered_count", job.get("recovered_count", 0))
    return int(total or 0), int(processed or 0), int(completed or 0), int(failed or 0), int(recovered or 0)


def _active_simulation_items(job: dict) -> list:
    finished_uuids = {
        item.get("uuid")
        for item in (job.get("completed_rows", []) or []) + (job.get("failed_items", []) or [])
        if item.get("uuid")
    }
    active = []
    for item in job.get("simulation_items", []) or []:
        if item.get("uuid") in finished_uuids:
            continue
        state = str(item.get("state") or "").lower()
        if state in ("submitted", "polling"):
            active.append(item)
    return active


def _autorun_context_for_simulation_job(job: dict, evolution_jobs: list[dict]) -> Optional[dict]:
    job_id = str(job.get("id") or "")
    if not job_id:
        return None

    for evolution_job in evolution_jobs:
        params = evolution_job.get("params") or {}
        if params.get("mode") != "auto-run" and not evolution_job.get("current_simulation_job_id"):
            continue

        rounds_total = evolution_job.get("rounds_total") or params.get("rounds")
        current_job_id = str(evolution_job.get("current_simulation_job_id") or "")
        if current_job_id == job_id:
            run_index = evolution_job.get("current_round")
            if run_index is None:
                run_index = len(evolution_job.get("history") or []) + 1
            return {
                "evolution_job_id": evolution_job.get("id"),
                "run_index": run_index,
                "rounds_total": rounds_total,
                "phase": evolution_job.get("current_phase"),
            }

        for history_item in evolution_job.get("history") or []:
            if str(history_item.get("simulation_job_id") or "") != job_id:
                continue
            return {
                "evolution_job_id": evolution_job.get("id"),
                "run_index": history_item.get("round"),
                "rounds_total": rounds_total,
                "phase": "history",
            }

    return None


def _format_autorun_context(context: Optional[dict]) -> Optional[str]:
    if not context:
        return None
    run_index = context.get("run_index")
    rounds_total = context.get("rounds_total")
    if run_index is None or rounds_total is None:
        run_text = "run=N/A"
    else:
        run_text = f"run={run_index}/{rounds_total}"
    evolution_job_id = context.get("evolution_job_id") or "N/A"
    phase = context.get("phase")
    phase_text = f" phase={phase}" if phase else ""
    return f"Auto-run: {run_text} evolution_job={evolution_job_id}{phase_text}"


def _format_running_job_progress(job: dict, *, max_items: int = 5,
                                 autorun_context: Optional[dict] = None) -> list[str]:
    total, processed, completed, failed, recovered = _job_counts(job)
    active = _active_simulation_items(job)
    lines = [
        f"Job {job.get('id', 'N/A')} ({job.get('status', 'unknown')})",
        f"Progress: {processed}/{total} processed, active={len(active)}",
        f"Completed={completed} failed={failed} recovered={recovered}",
    ]
    autorun_line = _format_autorun_context(autorun_context)
    if autorun_line:
        lines.insert(1, autorun_line)
    if job.get("progress_message"):
        lines.append(f"Message: {job['progress_message']}")
    quota = job.get("simulation_quota")
    if isinstance(quota, dict):
        remaining = quota.get("remaining", "N/A")
        limit = quota.get("limit", "N/A")
        lines.append(f"Quota: remaining={remaining} limit={limit}")

    if not active:
        lines.append("Active items: none recorded yet.")
        return lines

    lines.append("Active items:")
    for index, item in enumerate(active[:max_items], start=1):
        state = item.get("state") or "unknown"
        progress = _format_progress_value(item.get("last_progress"))
        poll_status = item.get("simulation_status") or item.get("last_poll_status") or "N/A"
        age = _format_iso_age(item.get("last_poll_at"))
        active_runtime = _format_seconds(item.get("active_runtime_seconds"))
        active_timeout = _format_seconds(item.get("active_timeout_seconds"))
        alpha = _short_text(item.get("alpha"), 80)
        lines.append(
            f"{index}. {progress} {state} poll={poll_status} "
            f"active={active_runtime}/{active_timeout} last={age}"
        )
        if item.get("simulation_url"):
            lines.append(f"   url={item['simulation_url']}")
        if alpha:
            lines.append(f"   code={alpha}")
    if len(active) > max_items:
        lines.append(f"... {len(active) - max_items} more active item(s)")
    return lines


def build_simulation_progress_message(job_id: Optional[str] = None) -> str:
    import cli_services as svc

    if job_id:
        job = svc.simulate_status(job_id)
        if job is None:
            return f"找不到 simulation job: {job_id}"
        jobs = [job]
    else:
        jobs = [job for job in svc.simulate_list() if job.get("status") == "running"]
        jobs.sort(key=lambda item: item.get("updated_at", ""), reverse=True)

    if not jobs:
        return "目前沒有正在執行的 simulation job。"

    evolution_jobs = svc.evolution_list()

    lines = ["Simulation progress"]
    for index, job in enumerate(jobs[:3]):
        if index:
            lines.append("")
        lines.extend(_format_running_job_progress(
            job,
            autorun_context=_autorun_context_for_simulation_job(job, evolution_jobs),
        ))
    if len(jobs) > 3:
        lines.append(f"\n... {len(jobs) - 3} more running job(s)")
    return "\n".join(lines)


def send_simulation_progress_message(job_id: Optional[str] = None) -> dict:
    text = build_simulation_progress_message(job_id=job_id)
    send_telegram_message(text)
    return {"status": "sent", "message": text}


def _extract_chat_from_update(update: dict) -> Optional[dict]:
    candidates = [
        update.get("message", {}).get("chat"),
        update.get("edited_message", {}).get("chat"),
        update.get("channel_post", {}).get("chat"),
        update.get("edited_channel_post", {}).get("chat"),
        update.get("my_chat_member", {}).get("chat"),
        update.get("chat_member", {}).get("chat"),
        update.get("callback_query", {}).get("message", {}).get("chat"),
    ]
    for chat in candidates:
        if isinstance(chat, dict) and "id" in chat:
            return chat
    return None


def set_telegram_chat_id(chat_id: str, env_path: Optional[str] = None) -> dict:
    target = env_path or os.path.join(SCRIPT_DIR, ".env")
    if not os.path.exists(target):
        with open(target, "a", encoding="utf-8"):
            pass
    set_key(target, "TELEGRAM_CHAT_ID", str(chat_id))
    return {"status": "updated", "env_path": target, "chat_id": str(chat_id)}


def discover_chat_id(*, limit: int = 20, write_env: bool = False, env_path: Optional[str] = None) -> dict:
    updates = _api_request(
        "getUpdates",
        params={"limit": limit, "timeout": 0},
        timeout=30,
    )
    seen_ids = set()
    chats = []
    for update in reversed(updates or []):
        chat = _extract_chat_from_update(update)
        if not chat:
            continue
        chat_id = str(chat.get("id"))
        if chat_id in seen_ids:
            continue
        seen_ids.add(chat_id)
        chats.append({
            "chat_id": chat_id,
            "type": chat.get("type"),
            "title": chat.get("title") or chat.get("username") or chat.get("first_name") or "",
            "username": chat.get("username"),
            "update_id": update.get("update_id"),
        })

    if not chats:
        return {
            "status": "no_updates",
            "message": "No Telegram updates found. Send a message like /start to the bot first.",
            "chats": [],
            "selected_chat_id": None,
            "env_updated": False,
        }

    selected_chat_id = chats[0]["chat_id"]
    result = {
        "status": "ok",
        "message": "Found recent Telegram chat IDs.",
        "chats": chats,
        "selected_chat_id": selected_chat_id,
        "env_updated": False,
    }
    if write_env:
        result["env_write_result"] = set_telegram_chat_id(selected_chat_id, env_path=env_path)
        result["env_updated"] = True
    return result


def send_login_issue_notification(reason: str,
                                  *,
                                  detail: str = "",
                                  cooldown_key: str = "auth-issue",
                                  cooldown_seconds: int = DEFAULT_NOTIFICATION_COOLDOWN) -> dict:
    try:
        _ensure_state_dir()
        state = _read_json_file(NOTIFICATION_STATE_FILE, {})
        now = time.time()
        last_sent = float(state.get(cooldown_key, 0))
        if now - last_sent < cooldown_seconds:
            return {
                "status": "skipped",
                "reason": "cooldown",
                "remaining_seconds": int(cooldown_seconds - (now - last_sent)),
            }

        lines = [
            "brain_viewer 登入狀態通知",
            reason,
        ]
        if detail:
            lines.append(detail)
        lines.append("請在 Telegram 使用 /refresh，或執行 python brain_cli.py auth login 重新登入。")
        send_telegram_message("\n".join(lines))
        state[cooldown_key] = now
        _write_json_file(NOTIFICATION_STATE_FILE, state)
        return {"status": "sent"}
    except TelegramConfigError:
        logging.info("Telegram login notification skipped because Telegram is not configured.")
        return {"status": "disabled"}


class TelegramBotRunner:
    def __init__(self, credentials_path: str, poll_timeout: int = DEFAULT_POLL_TIMEOUT):
        _, chat_id = _load_config()
        self.credentials_path = credentials_path
        self.poll_timeout = poll_timeout
        self.authorized_chat_id = str(chat_id)
        self.pending_persona_session: Optional[requests.Session] = None
        self.pending_persona_url: Optional[str] = None
        logging.info(
            "Telegram bot runner initialized: chat_id=%s credentials=%s",
            _mask_chat_id(self.authorized_chat_id),
            self.credentials_path,
        )
        self._register_command_menu()

    def _register_command_menu(self):
        try:
            result = set_telegram_commands()
            commands = ", ".join(f"/{item['command']}" for item in result["commands"])
            logging.info("Telegram command menu registered: %s", commands)
        except Exception as exc:
            logging.warning("Unable to register Telegram command menu: %s", exc)

    def _load_offset(self) -> Optional[int]:
        if not os.path.exists(OFFSET_FILE):
            return None
        with open(OFFSET_FILE, "r", encoding="utf-8") as fh:
            raw = fh.read().strip()
        return int(raw) if raw else None

    def _save_offset(self, offset: int):
        _ensure_state_dir()
        with atomic_text(OFFSET_FILE) as fh:
            fh.write(str(offset))

    def _get_updates(self, offset: Optional[int]) -> list:
        params = {
            "timeout": self.poll_timeout,
            "allowed_updates": json.dumps(["message", "callback_query"]),
        }
        if offset is not None:
            params["offset"] = offset
        logging.debug("Telegram getUpdates request: offset=%s timeout=%ss", offset, self.poll_timeout)
        result = _api_request("getUpdates", params=params, timeout=self.poll_timeout + 10)
        return result if isinstance(result, list) else []

    def _answer_callback(self, callback_id: str, text: str):
        _api_request(
            "answerCallbackQuery",
            http_method="POST",
            payload={"callback_query_id": callback_id, "text": text},
        )

    def _is_authorized_chat(self, chat_id: Optional[str]) -> bool:
        return str(chat_id or "") == self.authorized_chat_id

    def _help_text(self) -> str:
        return (
            "brain_viewer Telegram 指令\n"
            "/refresh 或 /refresh_session - 重新整理 WQ session\n"
            "/status 或 /stat - 查詢目前 session 與 job 狀態\n"
            "/progress 或 /sim_progress [job_id] - 查詢正在模擬的 job 進度\n"
            "/help 或 /start - 顯示這份說明"
        )

    def _handle_refresh(self):
        send_telegram_message("開始刷新 WQ session…")
        result = request_session_refresh(self.credentials_path)
        if result.get("status") == "logged_in":
            self.pending_persona_session = None
            self.pending_persona_url = None
        elif result.get("status") == "persona_required":
            self.pending_persona_session = result.get("session")
            self.pending_persona_url = result.get("persona_url")
            if self.pending_persona_session is None or not self.pending_persona_url:
                self.pending_persona_session, self.pending_persona_url = load_pending_persona_session(
                    self.credentials_path
                )

    def _handle_status(self):
        send_telegram_message(build_status_message(self.credentials_path))

    def _handle_progress(self, job_id: Optional[str] = None):
        send_telegram_message(build_simulation_progress_message(job_id=job_id))

    def _handle_persona_complete(self):
        session = self.pending_persona_session
        persona_url = self.pending_persona_url
        if session is None or not persona_url:
            session, persona_url = load_pending_persona_session(self.credentials_path)

        if session is None or not persona_url:
            send_telegram_message("目前沒有待完成的 Persona 驗證，請重新執行 /refresh。")
            return
        try:
            response = session.post(persona_url, timeout=15)
            if not response.ok:
                send_telegram_message(f"Persona 驗證提交失敗：HTTP {response.status_code}")
                return
            if not save_login_cookies(session):
                send_telegram_message("無法保存 Session，請重新執行 /refresh。")
                return
            self.pending_persona_session = None
            self.pending_persona_url = None
            send_telegram_message("Persona 驗證完成，Session 已刷新成功。")
        except requests.exceptions.Timeout:
            send_telegram_message("Persona 驗證確認逾時，請重新按一次按鈕或執行 /refresh。")
        except requests.exceptions.RequestException as exc:
            send_telegram_message(f"Persona 驗證確認失敗：{exc}")

    def _handle_message(self, message: dict):
        chat_id = str(message.get("chat", {}).get("id", ""))
        if not self._is_authorized_chat(chat_id):
            logging.warning("Ignored Telegram message from unauthorized chat_id=%s", _mask_chat_id(chat_id))
            return
        text = (message.get("text") or "").strip()
        if not text:
            logging.info("Ignored Telegram message without text from authorized chat.")
            return

        command = text.split()[0].split("@")[0].lower()
        logging.info("Handling Telegram command: %s", command)
        if command in ("/refresh", "/refresh_session"):
            self._handle_refresh()
        elif command in ("/status", "/stat"):
            self._handle_status()
        elif command in ("/progress", "/sim_progress", "/simulation_progress"):
            parts = text.split(maxsplit=1)
            self._handle_progress(parts[1].strip() if len(parts) > 1 else None)
        elif command in ("/help", "/start"):
            send_telegram_message(self._help_text())
        else:
            send_telegram_message("未知指令。\n\n" + self._help_text())

    def _handle_callback(self, callback: dict):
        message = callback.get("message", {})
        chat_id = str(message.get("chat", {}).get("id", ""))
        if not self._is_authorized_chat(chat_id):
            logging.warning("Ignored Telegram callback from unauthorized chat_id=%s", _mask_chat_id(chat_id))
            return

        if callback.get("data") == PERSONA_CALLBACK_DATA:
            logging.info("Handling Telegram Persona completion callback.")
            self._handle_persona_complete()

        if callback.get("id"):
            try:
                self._answer_callback(callback["id"], "已收到")
            except Exception as exc:
                # An expired callback must not replay Persona completion.
                logging.warning("Telegram callback acknowledgement failed (%s)", type(exc).__name__)

    def _dispatch_update(self, uid, update):
        # Keep a bounded retry budget even across poller restarts. Never persist
        # message contents or exception strings (which may include the bot token).
        retry = Path(STATE_DIR, "retry", f"{uid}.json")
        quarantine = Path(STATE_DIR, "quarantine", f"{uid}.json")
        if quarantine.is_file():
            return
        try:
            if "message" in update:
                self._handle_message(update["message"])
            elif "callback_query" in update:
                self._handle_callback(update["callback_query"])
        except Exception as exc:
            previous = _read_json_file(retry, {})
            attempts = previous.get("attempts", 0) + 1
            now = _dt.datetime.now().isoformat()
            record = dict(update_id=uid, attempts=attempts, error=type(exc).__name__,
                          first_failed_at=previous.get("first_failed_at", now), last_failed_at=now)
            exhausted = attempts >= UPDATE_ATTEMPTS
            with atomic_text(quarantine if exhausted else retry) as fh:
                json.dump(record, fh)
            if not exhausted:
                raise
            logging.error("Quarantined Telegram update %s after %s failures (%s)",
                          uid, attempts, record["error"])
        retry.unlink(missing_ok=True)

    def _acquire_polling_lock(self, stop=None, once: bool = False):
        """Only one process may getUpdates for a bot token.

        The worker's internal telegram thread and a standalone
        ``telegram run`` process used to poll concurrently: Telegram
        delivered the same update to both (409 conflicts in between),
        so one /refresh produced two Persona inquiries.  Whoever holds
        this flock polls; the other stands by and takes over if the
        holder exits.
        """
        if stop is not None and stop.is_set():
            return None
        _ensure_state_dir()
        lock_file = open(os.path.join(STATE_DIR, "polling.lock"), "a+")
        announced = False
        try:
            while True:
                try:
                    fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return lock_file
                except BlockingIOError:
                    if once:
                        lock_file.close()
                        return None
                    if not announced:
                        logging.info("Another Telegram poller is active; standing by.")
                        announced = True
                if stop is not None:
                    if stop.wait(5):
                        lock_file.close()
                        return None
                else:
                    time.sleep(5)
        except BaseException:
            lock_file.close()
            raise

    def run(self, once: bool = False, *, health=None, stop=None):
        lock_file = self._acquire_polling_lock(stop, once=once)
        if lock_file is None:
            return
        try:
            self._run_locked(once=once, health=health, stop=stop)
        finally:
            lock_file.close()  # closing releases the flock

    def _run_locked(self, once: bool = False, *, health=None, stop=None):
        offset = self._load_offset()
        handled = set()
        consecutive_failures = 0
        while stop is None or not stop.is_set():
            failure = None
            try:
                updates = self._get_updates(offset)
                if health:
                    health(last_successful_poll_at=_dt.datetime.now().isoformat())
                for update in updates:
                    try:
                        uid = update["update_id"]
                        if type(uid) is not int:
                            raise ValueError("Invalid Telegram update ID")
                        if offset is not None and uid < offset:
                            continue
                        # A poller running older code (no flock) may have
                        # already handled this update and saved the offset
                        # while our getUpdates was in flight.
                        try:
                            saved_offset = self._load_offset()
                        except (OSError, ValueError):
                            saved_offset = None
                        if saved_offset is not None and uid < saved_offset:
                            offset = saved_offset
                            continue
                        if uid not in handled:
                            self._dispatch_update(uid, update)
                            handled.add(uid)
                        # Never acknowledge across an earlier failure in this batch.
                        if failure is None:
                            self._save_offset(uid + 1)
                            offset = uid + 1
                            handled.discard(uid)
                    except Exception as exc:
                        logging.error("Telegram update failed (%s)", type(exc).__name__)
                        failure = exc
            except Exception as exc:
                logging.error("Telegram poll failed (%s)", type(exc).__name__)
                failure = exc
            consecutive_failures = consecutive_failures + 1 if failure else 0
            if health and consecutive_failures >= POLL_FAILURE_LIMIT:
                # The monitor counts this failure and owns the restart/backoff loop.
                raise failure
            if health:
                health(last_error=type(failure).__name__ if failure else None)
            if once:
                if failure:
                    raise failure
                return
            delay = 5 if failure else 1
            if stop is None:
                time.sleep(delay)
            else:
                stop.wait(delay)
