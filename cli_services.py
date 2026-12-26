#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
cli_services.py — Pure-Python service layer for brain_cli.py.

Shared services for CLI commands, MCP tools and the background worker.
"""

from __future__ import annotations

import csv
import datetime
import hashlib
import itertools
import json
import logging
import math
import os
import re
import sqlite3
import sys
import time
import uuid as _uuid_mod
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Event, Lock, RLock, Thread
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin

import pandas as pd
import requests
from alpha_registry import alpha_id_from_link, get_registry
from job_files import atomic_text, lease
from wq_session import (
    BRAIN_API_BASE,
    BrainSession,
    alpha_url,
    simulation_url as checked_simulation_url,
    auth_timing,
    authenticate_with_brain,
    build_session_from_credentials,
    clear_login_state,
    extract_persona_url,
    get_session_for_request,
    load_pending_persona_session,
    load_persisted_session,
    save_login_cookies,
)

# ---------------------------------------------------------------------------
# Paths / constants
# ---------------------------------------------------------------------------

SCRIPT_DIR      = os.path.dirname(os.path.abspath(__file__))
DATASETS_DIR    = os.path.join(SCRIPT_DIR, "datasets")
OPERATORS_DIR   = os.path.join(SCRIPT_DIR, "operators")
TEMPLATES_DIR   = os.path.join(SCRIPT_DIR, "templates")
ALPHAS_DIR      = os.path.join(SCRIPT_DIR, "alphas")
DATA_DIR        = os.path.join(SCRIPT_DIR, "data")
ALPHA_DETAILS_DIR = os.path.join(DATA_DIR, "alpha_details")
ALPHA_PNL_DIR = os.path.join(DATA_DIR, "alpha_pnl")
CREDS_PATH      = os.path.join(SCRIPT_DIR, "credentials.json")
CLI_STATE_DIR   = os.path.join(SCRIPT_DIR, ".brain_cli")
JOBS_DIR        = os.path.join(CLI_STATE_DIR, "jobs")
STOP_DIR        = os.path.join(CLI_STATE_DIR, "stop")
DATASETS_API    = f"{BRAIN_API_BASE}/data-sets"
DATAFIELDS_API  = f"{BRAIN_API_BASE}/data-fields"
DATASETS_DB_NAME = "datasets.sqlite"
OPERATORS_API   = f"{BRAIN_API_BASE}/operators"
OPERATORS_FILE  = os.path.join(OPERATORS_DIR, "operators.json")
OPERATOR_DOCS_DIR = os.path.join(OPERATORS_DIR, "docs")
DEFAULT_DATA_FIELD_OPTION = {
    "instrumentType": "EQUITY",
    "region": "USA",
    "universe": "TOP3000",
    "delay": 1,
}
DATASET_FIELD_COLUMNS = [
    "Field",
    "Description",
    "Type",
    "Region",
    "Delay",
    "Universe",
    "Coverage",
    "Users",
    "Alphas",
]

SIM_CSV_HEADER = [
    "passed", "delay", "region", "neutralization", "decay", "truncation",
    "sharpe", "fitness", "turnover", "weight", "subsharpe", "correlation",
    "universe", "link", "code",
]

PARAM_COLUMNS = ["code", "decay", "delay", "neutralization", "region", "truncation", "universe"]
SIMULATION_RATE_LIMIT_HEADERS = {
    "limit": "x-ratelimit-limit",
    "remaining": "x-ratelimit-remaining",
    "reset_seconds": "x-ratelimit-reset",
}
SIMULATION_ERROR_STATUSES = {"ERROR", "TIMEOUT", "FAIL", "CANCELLED"}
SIMULATION_DONE_STATUSES = {"COMPLETE", "WARNING"}
SIMULATION_TRANSIENT_POLL_STATUSES = {500, 502, 503, 504}
SIMULATION_POLL_BACKOFF_MAX_SECONDS = 60.0
SIMULATION_AUTH_REFRESH_POLL_SECONDS = 10.0
SIMULATION_ACTIVE_TIMEOUT_SECONDS = 30 * 60
SIMULATION_MAX_WORKERS = 7
HEARTBEAT_SECONDS = 15
SIMULATION_SUBMIT_INTERVAL_SECONDS = 5.0
SIMULATION_429_FALLBACK_WAIT_SECONDS = 60
SIMULATION_JOB_WAIT_STALE_SECONDS = 15 * 60
SIMULATION_JOB_WAIT_TIMEOUT_SECONDS = 6 * 60 * 60
_JOB_STORE_LOCK = RLock()
SIMULATION_EXPERIMENT_KEYS = ["concept", "branch", "params_file", "meta_file"]
SIMULATION_META_ALIGNMENT_KEYS = [
    "code",
    "region",
    "delay",
    "universe",
    "neutralization",
    "decay",
    "truncation",
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _ensure_dirs():
    for d in [
        CLI_STATE_DIR,
        JOBS_DIR,
        STOP_DIR,
        DATA_DIR,
        ALPHA_DETAILS_DIR,
        ALPHA_PNL_DIR,
        TEMPLATES_DIR,
        ALPHAS_DIR,
        DATASETS_DIR,
        OPERATORS_DIR,
        OPERATOR_DOCS_DIR,
    ]:
        os.makedirs(d, exist_ok=True)


def _int_header(headers, name: str) -> Optional[int]:
    value = headers.get(name)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _simulation_rate_limit_from_headers(headers) -> Optional[dict]:
    values = {
        key: _int_header(headers, header_name)
        for key, header_name in SIMULATION_RATE_LIMIT_HEADERS.items()
    }
    if all(value is None for value in values.values()):
        return None

    now = datetime.datetime.now()
    reset_seconds = values.get("reset_seconds")
    reset_at = None
    if reset_seconds is not None:
        reset_at = (now + datetime.timedelta(seconds=max(reset_seconds, 0))).isoformat()

    return {
        "limit": values.get("limit"),
        "remaining": values.get("remaining"),
        "reset_seconds": reset_seconds,
        "reset_at": reset_at,
        "observed_at": now.isoformat(),
    }


def _seconds_until_iso(iso_value: Optional[str]) -> Optional[int]:
    if not iso_value:
        return None
    try:
        reset_at = datetime.datetime.fromisoformat(iso_value)
    except (TypeError, ValueError):
        return None
    return max(int((reset_at - datetime.datetime.now()).total_seconds()), 0)


def _retry_after_seconds(headers, default: float = 10.0) -> float:
    value = headers.get("Retry-After")
    if value is None:
        return default
    try:
        return max(float(value), 0.0)
    except (TypeError, ValueError):
        return default


def _format_seconds(seconds: float) -> str:
    total = max(int(round(seconds)), 0)
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def _now_iso() -> str:
    return datetime.datetime.now().isoformat()


def _parse_iso_datetime(value: Any) -> Optional[datetime.datetime]:
    if not value:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone().replace(tzinfo=None)
    return parsed


def _seconds_since_iso(value: Any) -> Optional[float]:
    parsed = _parse_iso_datetime(value)
    if parsed is None:
        return None
    return max((datetime.datetime.now() - parsed).total_seconds(), 0.0)


def _is_process_running(pid: Any) -> bool:
    try:
        pid_int = int(pid)
    except (TypeError, ValueError, OverflowError):
        return False
    if pid_int <= 0:
        return False
    try:
        os.kill(pid_int, 0)
    except (OSError, OverflowError):
        return False
    return True


def _simulation_job_executor(job: dict) -> str:
    params = job.get("params") or {}
    if not isinstance(params, dict):
        params = {}
    executor = job.get("executor") or params.get("executor") or "worker"
    return str(executor or "worker")


def _sleep_with_stop(stop_flag, seconds: float) -> bool:
    deadline = time.monotonic() + max(float(seconds), 0.0)
    while True:
        if stop_flag.check():
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        time.sleep(min(30, remaining))


class AmbiguousSimulation(ValueError):
    """A remote result cannot safely be assigned to this input."""


def _check_reference(job, uid, refs):
    # Run under the manifest write lock before publishing a remote reference.
    for source in ("simulation_items", "failed_items", "completed_rows"):
        for other in job.get(source, []):
            if other.get("uuid") == uid:
                continue
            if source == "completed_rows":
                # A poll can reveal an ID that a legacy row stores only in its link.
                row = other.get("row")
                if refs.get("alpha_id") and row and len(row) > 13 and alpha_id_from_link(row[13]) == refs["alpha_id"]:
                    raise AmbiguousSimulation("alpha_id already belongs to another input")
            elif not other.get("uuid"):
                continue
            for key in ("simulation_url", "alpha_id"):
                if refs.get(key) and refs[key] == other.get(key):
                    raise AmbiguousSimulation(f"{key} already belongs to another input")


def _check_details(payload, alpha_id, simulation):
    regular = payload.get("regular")
    code = regular.get("code") if isinstance(regular, dict) else regular
    settings = payload.get("settings") or {}
    if (payload.get("id", alpha_id) != alpha_id or
            (code is not None and str(code).strip() != simulation["code"].strip()) or
            not isinstance(settings, dict) or
            any(settings.get(k, v) != v for k, v in _effective_settings(simulation).items())):
        raise AmbiguousSimulation("Alpha details conflict with input ID, expression or settings")
    metrics = payload.get("is") or {}
    if any(type(metrics.get(k)) not in (float, int) or not math.isfinite(metrics[k])
           for k in ("sharpe", "fitness", "turnover")):
        raise ValueError("Incomplete alpha details")


def _simulation_params_by_uuid_or_alpha(job: dict, item: dict) -> Optional[dict]:
    params = job["params"]["params"]
    code = str(item.get("alpha") or "").strip()
    matches = [p for p in params if item.get("uuid") and p.get("uuid") == item["uuid"]]
    settings = item.get("effective_settings") or {}
    if not isinstance(settings, dict):
        return None
    if not matches and code:
        # Legacy jobs generated UUIDs inside the executor. Never override a conflicting ID.
        matches = [p for p in params if str(p.get("code", "")).strip() == code
                   and not (p.get("uuid") and item.get("uuid"))
                   and all(settings.get(k, v) == v for k, v in _effective_settings(p).items())]
    if len(matches) != 1:
        return None
    param = matches[0]
    if code and code != param["code"].strip():
        return None
    if any(settings.get(k, v) != v for k, v in _effective_settings(param).items()):
        return None
    return dict(param)


def _refresh_simulation_summary(job: dict):
    completed_rows = job.get("completed_rows") or []
    failed_items = job.get("failed_items") or []
    recovered_items = job.get("recovered_items") or []
    payload = job.get("params")
    params = (payload.get("params") or []) if isinstance(payload, dict) else []
    total = job.get("total_count") or len(params)
    completed_count = len(completed_rows)
    failed_count = len(failed_items)
    recovered_count = len(recovered_items)
    processed_count = completed_count + failed_count
    job["total_count"] = total
    job["completed_count"] = completed_count
    job["failed_count"] = failed_count
    job["recovered_count"] = recovered_count
    job["processed_count"] = processed_count
    job["fully_successful"] = completed_count == total and failed_count == 0
    job["summary"] = {
        "status": job.get("status"),
        "total_count": total,
        "processed_count": processed_count,
        "completed_count": completed_count,
        "failed_count": failed_count,
        "recovered_count": recovered_count,
    }


def _request_with_rate_limit_retry(session: requests.Session, method: str, url: str,
                                   *, max_retries: int = 5, progress_cb=None,
                                   retry_context: str = "request", **kwargs) -> requests.Response:
    """Retry transient WQ API throttling/server failures without hiding auth errors."""
    for attempt in range(max_retries + 1):
        response = getattr(session, method)(url, **kwargs)
        if response.status_code == 429:
            if attempt >= max_retries:
                return response
            retry_after = int(response.headers.get("Retry-After", 300))
            if progress_cb:
                progress_cb(f"Rate limited during {retry_context}; retrying in {retry_after}s…")
            time.sleep(retry_after)
            continue
        if response.status_code in SIMULATION_TRANSIENT_POLL_STATUSES:
            if attempt >= max_retries:
                return response
            if progress_cb:
                progress_cb(f"WQ server returned {response.status_code} during {retry_context}; retrying in 10s…")
            time.sleep(10)
            continue
        return response
    return response


def _format_coverage(coverage_raw: Any) -> str:
    if coverage_raw is None:
        return ""
    try:
        return f"{int(round(float(coverage_raw) * 100))}%"
    except Exception:
        return str(coverage_raw)


def _operator_metadata_row(operator: dict) -> dict:
    return {
        "name": operator.get("name", ""),
        "category": operator.get("category", ""),
        "scope": operator.get("scope") or [],
        "definition": operator.get("definition", ""),
        "description": operator.get("description", ""),
        "documentation": operator.get("documentation"),
        "level": operator.get("level"),
    }


_ensure_dirs()


def _sanitize_filename(name: str) -> str:
    for ch in '<>:"/\\|?*':
        name = name.replace(ch, "_")
    return name.strip() or "template"


def _row_passed_bool(value: Any) -> bool:
    text = str(value).strip().upper()
    if text == "PASS":
        return True
    try:
        return float(value) > 0
    except (TypeError, ValueError):
        return False


def _notify_login_issue(reason: str, detail: str = "", cooldown_key: str = "auth-issue"):
    try:
        from telegram_integration import send_login_issue_notification

        send_login_issue_notification(reason, detail=detail, cooldown_key=cooldown_key)
    except Exception as exc:
        logging.warning("Unable to send Telegram auth notification: %s", exc)


def _request_interactive_session_refresh(credentials_path: str,
                                         *,
                                         reason: str,
                                         response: Optional[requests.Response] = None,
                                         session: Optional[requests.Session] = None,
                                         persona_url: Optional[str] = None) -> dict:
    try:
        from telegram_integration import request_session_refresh

        return request_session_refresh(
            credentials_path,
            reason=reason,
            response=response,
            session=session,
            persona_url=persona_url,
        )
    except Exception as exc:
        logging.warning("Unable to start Telegram session refresh flow: %s", exc)
        _notify_login_issue(
            reason,
            detail="Use Telegram /refresh or run python brain_cli.py auth login to refresh the WQ session.",
            cooldown_key="interactive-session-refresh-fallback",
        )
        return {"status": "notification_failed", "message": str(exc)}


def _short_alpha(text: Any, limit: int = 500) -> str:
    value = str(text or "").strip()
    if len(value) <= limit:
        return value
    return value[:limit - 3] + "..."


def _write_alpha_details_payload(alpha_id: str, payload: dict) -> str:
    os.makedirs(ALPHA_DETAILS_DIR, exist_ok=True)
    output_path = os.path.join(ALPHA_DETAILS_DIR, f"{alpha_id}.json")
    with atomic_text(output_path) as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
    return output_path


def _alpha_pnl_headers(payload: dict) -> List[str]:
    properties = ((payload.get("schema") or {}).get("properties") or [])
    headers = [str(prop.get("name") or "").strip() for prop in properties if prop.get("name")]
    return headers or ["date", "pnl", "risk-neutralized-pnl", "investability-constrained-pnl"]


def _write_alpha_pnl_payload(alpha_id: str, payload: dict, *, output_path: Optional[str] = None,
                             output_format: str = "json") -> str:
    output_format = (output_format or "json").lower()
    os.makedirs(ALPHA_PNL_DIR, exist_ok=True)
    output_path = output_path or os.path.join(ALPHA_PNL_DIR, f"{alpha_id}.{output_format}")

    if output_format == "json":
        with open(output_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
        return output_path

    if output_format == "csv":
        records = payload.get("records") or []
        headers = _alpha_pnl_headers(payload)
        with open(output_path, "w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(headers)
            for record in records:
                writer.writerow([record.get(key) for key in headers] if isinstance(record, dict) else record)
        return output_path

    raise ValueError(f"Unsupported PnL output format: {output_format}")


def _resolve_alpha_pnl_identifier(identifier: str) -> dict:
    identifier = str(identifier or "").strip()
    alpha = get_registry().get_alpha(identifier) if identifier else None
    alpha_id = None
    alpha_hash = None
    resolved_by = None
    if alpha:
        alpha_id = (
            alpha.get("resolved_alpha_id")
            or alpha.get("canonical_alpha_id")
            or alpha.get("alpha_id")
        )
        alpha_hash = alpha.get("alpha_hash")
        resolved_by = alpha.get("resolved_by")
    if not alpha_id:
        alpha_id = identifier
    return {
        "identifier": identifier,
        "alpha_id": alpha_id,
        "alpha_hash": alpha_hash,
        "resolved_by": resolved_by,
        "registry_match": bool(alpha),
    }


def _alpha_pnl_cache_path(alpha_id: str) -> str:
    return os.path.join(ALPHA_PNL_DIR, f"{alpha_id}.json")


def _load_cached_alpha_pnl_payload(alpha_id: str) -> Optional[dict]:
    cache_path = _alpha_pnl_cache_path(alpha_id)
    if not os.path.exists(cache_path):
        return None
    with open(cache_path, "r", encoding="utf-8") as fh:
        payload = json.load(fh)
    if not isinstance(payload, dict):
        raise ValueError(f"Cached PnL payload is not a JSON object: {cache_path}")
    return payload


def _load_or_fetch_alpha_pnl_payload(identifier: str, *, credentials_path: str = CREDS_PATH,
                                     use_cache: bool = True, refresh_pnl: bool = False) -> dict:
    resolved = _resolve_alpha_pnl_identifier(identifier)
    alpha_id = resolved.get("alpha_id")
    if not alpha_id:
        return {"status": "error", "message": "Alpha ID is required.", **resolved}

    if use_cache and not refresh_pnl:
        try:
            payload = _load_cached_alpha_pnl_payload(alpha_id)
        except (OSError, ValueError) as exc:
            return {
                "status": "error",
                "message": f"Unable to load cached PnL for alpha {alpha_id}: {exc}",
                **resolved,
            }
        if payload is not None:
            return {
                "status": "ok",
                "payload": payload,
                "source": "cache",
                "output_file": _alpha_pnl_cache_path(alpha_id),
                **resolved,
            }

    fetched = alpha_pnl(
        identifier,
        output_format="json",
        include_records=True,
        credentials_path=credentials_path,
    )
    if str(fetched.get("status", "")).lower() == "error":
        return {
            "status": "error",
            "message": fetched.get("message") or "Unable to fetch alpha PnL.",
            **resolved,
        }
    payload = {
        "schema": fetched.get("schema"),
        "records": fetched.get("records") or [],
    }
    return {
        "status": "ok",
        "payload": payload,
        "source": "api",
        "output_file": fetched.get("output_file"),
        "alpha_id": fetched.get("alpha_id") or alpha_id,
        "alpha_hash": fetched.get("alpha_hash") or resolved.get("alpha_hash"),
        "identifier": resolved.get("identifier"),
        "resolved_by": resolved.get("resolved_by"),
        "registry_match": resolved.get("registry_match"),
    }


def _alpha_pnl_series_by_date(payload: dict, field: str = "pnl") -> Tuple[Dict[str, float], int]:
    headers = _alpha_pnl_headers(payload)
    if "date" not in headers:
        raise ValueError("PnL payload does not include a date field.")
    if field not in headers:
        raise ValueError(
            f"PnL payload does not include field {field!r}. "
            f"Available fields: {', '.join(headers)}"
        )

    date_idx = headers.index("date")
    value_idx = headers.index(field)
    series: Dict[str, float] = {}
    skipped = 0

    for record in payload.get("records") or []:
        if isinstance(record, dict):
            date_value = record.get("date")
            raw_value = record.get(field)
        elif isinstance(record, (list, tuple)) and len(record) > max(date_idx, value_idx):
            date_value = record[date_idx]
            raw_value = record[value_idx]
        else:
            skipped += 1
            continue

        date = str(date_value or "").strip()
        if not date:
            skipped += 1
            continue
        try:
            value = float(raw_value)
        except (TypeError, ValueError):
            skipped += 1
            continue
        if not math.isfinite(value):
            skipped += 1
            continue
        series[date] = value

    return series, skipped


def _pearson_correlation(left: List[float], right: List[float]) -> Optional[float]:
    if len(left) != len(right) or len(left) < 2:
        return None
    left_mean = sum(left) / len(left)
    right_mean = sum(right) / len(right)
    numerator = 0.0
    left_sum_sq = 0.0
    right_sum_sq = 0.0
    for left_value, right_value in zip(left, right):
        left_delta = left_value - left_mean
        right_delta = right_value - right_mean
        numerator += left_delta * right_delta
        left_sum_sq += left_delta * left_delta
        right_sum_sq += right_delta * right_delta
    denominator = math.sqrt(left_sum_sq * right_sum_sq)
    if denominator == 0:
        return None
    return numerator / denominator


def _notify_simulation_job_complete(job: dict):
    try:
        from telegram_integration import send_telegram_message

        summary = job.get("summary") or {}
        result_file = job.get("result_file") or "N/A"
        lines = [
            "Simulation job completed",
            f"Job: {job.get('id', 'N/A')}",
            f"Status: {job.get('status', 'unknown')}",
            (
                "Summary: "
                f"processed={summary.get('processed_count', job.get('processed_count', 0))}/"
                f"{summary.get('total_count', job.get('total_count', 0))} "
                f"completed={summary.get('completed_count', job.get('completed_count', 0))} "
                f"failed={summary.get('failed_count', job.get('failed_count', 0))} "
                f"recovered={summary.get('recovered_count', job.get('recovered_count', 0))}"
            ),
            f"Result file: {result_file}",
        ]
        if job.get("error"):
            lines.append(f"Error: {_short_alpha(job['error'], 1000)}")
        send_telegram_message("\n".join(lines))
    except Exception as exc:
        logging.warning("Unable to send Telegram simulation job notification: %s", exc)


# ---------------------------------------------------------------------------
# Job state store (file-backed)
# ---------------------------------------------------------------------------

class JobStore:
    """Simple file-backed job state manager under .brain_cli/jobs/."""

    @staticmethod
    def create(job_type: str, params: dict, extra: Optional[dict] = None, *, job_id=None) -> str:
        with _JOB_STORE_LOCK, lease(Path(JOBS_DIR, ".writes")):
            job_id = job_id or _uuid_mod.uuid4().hex[:12]
            if JobStore.get(job_id) is not None:
                raise ValueError("Job ID already exists")
            now    = datetime.datetime.now().isoformat()
            job    = {
                "id":         job_id,
                "type":       job_type,
                "status":     "pending",
                "created_at": now,
                "updated_at": now,
                "params":     params,
                "result_file": None,
                "error":      None,
                "pid":        None,
            }
            if extra:
                job.update(extra)
            JobStore._write(job_id, job)
            return job_id

    @staticmethod
    def get(job_id: str) -> Optional[dict]:
        with _JOB_STORE_LOCK:
            p = os.path.join(JOBS_DIR, f"{job_id}.json")
            if not os.path.exists(p):
                return None
            with open(p, "r", encoding="utf-8") as fh:
                return json.load(fh)

    @staticmethod
    def update(job_id: str, **kwargs):
        with _JOB_STORE_LOCK, lease(Path(JOBS_DIR, ".writes")):
            job = JobStore.get(job_id)
            if job is None:
                return
            job.update(kwargs)
            job["updated_at"] = datetime.datetime.now().isoformat()
            JobStore._write(job_id, job)

    @staticmethod
    def mutate(job_id: str, mutator):
        with _JOB_STORE_LOCK, lease(Path(JOBS_DIR, ".writes")):
            job = JobStore.get(job_id)
            if job is None:
                return None
            mutator(job)
            job["updated_at"] = datetime.datetime.now().isoformat()
            JobStore._write(job_id, job)
            return job

    @staticmethod
    def list_jobs(job_type: Optional[str] = None) -> List[dict]:
        with _JOB_STORE_LOCK:
            jobs = []
            for fn in os.listdir(JOBS_DIR):
                if fn.endswith(".json"):
                    p = os.path.join(JOBS_DIR, fn)
                    try:
                        with open(p, "r", encoding="utf-8") as fh:
                            j = json.load(fh)
                        if not isinstance(j, dict) or j.get("id") != fn[:-5]:
                            logging.error("Invalid job manifest %s", p)
                            continue
                        if job_type is None or j.get("type") == job_type:
                            jobs.append(j)
                    except (OSError, ValueError):
                        logging.exception("Unreadable job %s", p)
            jobs.sort(key=lambda x: str(x.get("created_at", "")), reverse=True)
            return jobs

    @staticmethod
    def _write(job_id: str, job: dict):
        with _JOB_STORE_LOCK:
            p = os.path.join(JOBS_DIR, f"{job_id}.json")
            with atomic_text(p) as fh:
                json.dump(job, fh, indent=2)

    @staticmethod
    def request_stop(job_id: str):
        Path(STOP_DIR, f"{job_id}.stop").touch()

    @staticmethod
    def is_stop_requested(job_id: str) -> bool:
        return os.path.exists(os.path.join(STOP_DIR, f"{job_id}.stop"))

    @staticmethod
    def clear_stop(job_id: str):
        p = os.path.join(STOP_DIR, f"{job_id}.stop")
        if os.path.exists(p):
            os.remove(p)


# ---------------------------------------------------------------------------
# Auth service
# ---------------------------------------------------------------------------

def wq_authenticate(credentials_path: str = CREDS_PATH) -> Tuple[Optional[requests.Session], Optional[str], Optional[str]]:
    """
    Attempt WQ Brain authentication.

    Returns
    -------
    (session, None, None)          – on success
    (session, "persona", url)      – on Persona challenge
    (None, "error", message)       – on failure
    """
    try:
        session = load_persisted_session(credentials_path) or build_session_from_credentials(credentials_path)
    except FileNotFoundError:
        return None, "error", f"Credentials file not found: {credentials_path}"
    except Exception as exc:
        return None, "error", f"Error reading credentials: {exc}"

    try:
        return authenticate_with_brain(session)
    except requests.exceptions.Timeout:
        return None, "error", "Connection timed out."
    except requests.exceptions.RequestException as exc:
        return None, "error", f"Network error: {exc}"


def auth_login_status(credentials_path: str = CREDS_PATH) -> dict:
    """Return login status without starting a new Persona inquiry."""
    pending_session, pending_url = load_pending_persona_session(credentials_path)
    if pending_session is not None and pending_url:
        return dict(auth_timing(None), status="persona_pending", persona_url=pending_url,
                    persona_created_at=getattr(pending_session, "persona_created_at", None),
                    next_action="complete", expired_action="renew",
                    message="Verify the Persona link, then complete. Renew an expired link.")

    session = load_persisted_session(credentials_path)
    if session is None:
        return dict(auth_timing(None), status="not_logged_in", next_action="start",
                    message="No saved WQ session. Run auth login to start a Persona flow.")
    login_time = session.login_time
    info = auth_timing(login_time)
    info["login_age"] = str(datetime.datetime.now() - login_time).split(".")[0] if login_time else None
    try:
        response = session.options(f"{BRAIN_API_BASE}/simulations", timeout=10)
    except requests.exceptions.RequestException as exc:
        return dict(info, status="failed", message=f"Network error: {exc}", next_action="retry_status")
    if response.status_code == 200:
        return dict(info, status="logged_in", message="Saved session is valid.",
                    last_validated_at=_now_iso(), next_action=None)
    if response.status_code == 401:
        return dict(info, status="expired", remaining_seconds=0, next_action="start",
                    message="Saved session is expired. Run auth login to start a Persona flow.")
    return dict(info, status="unknown", message=f"Session check returned HTTP {response.status_code}.",
                next_action="retry_status")


def auth_persona_complete(session: requests.Session, persona_url: str,
                          poll_interval: int = 5, max_attempts: int = 60,
                          progress_cb=None) -> Tuple[bool, str]:
    """
    Poll persona completion.  Returns (success, message).
    Caller should open *persona_url* in a browser before calling this.
    """
    for attempt in range(max_attempts):
        if progress_cb:
            progress_cb(f"Polling persona verification ({attempt + 1}/{max_attempts})…")
        try:
            r = session.post(persona_url, timeout=15)
            if r.ok:
                if not save_login_cookies(session):
                    return False, "Session cookies were not saved."
                return True, "Persona verification complete."
            if r.status_code == 410:
                return False, "Persona link expired. Renew the inquiry."
            time.sleep(poll_interval)
        except requests.exceptions.RequestException:
            time.sleep(poll_interval)
    return False, "Persona verification timed out."


def auth_complete_from_credentials(credentials_path: str = CREDS_PATH,
                                   poll_interval: int = 5,
                                   progress_cb=None) -> dict:
    """
    Full login flow including persona polling.  Suitable for CLI --wait mode.
    Returns dict with keys: status, session (or None), message.
    """
    pending_session, pending_url = load_pending_persona_session(credentials_path)
    if pending_session is not None and pending_url:
        if progress_cb:
            progress_cb(f"Reusing pending Persona URL:\n  {pending_url}\nThen wait…")
        ok, msg = auth_persona_complete(pending_session, pending_url, poll_interval=poll_interval,
                                        progress_cb=progress_cb)
        if ok:
            return {"status": "logged_in", "session": pending_session, "message": msg}
        return {"status": "failed", "session": None, "message": msg}

    session, kind, detail = wq_authenticate(credentials_path)
    if kind is None:
        return {"status": "logged_in", "session": session, "message": "Authentication successful."}
    if kind == "persona":
        if progress_cb:
            progress_cb(f"Persona required. Open this URL in a browser:\n  {detail}\nThen wait…")
        ok, msg = auth_persona_complete(session, detail, poll_interval=poll_interval,
                                        progress_cb=progress_cb)
        if ok:
            return {"status": "logged_in", "session": session, "message": msg}
        return {"status": "failed", "session": None, "message": msg}
    return {"status": "failed", "session": None, "message": detail}


# ---------------------------------------------------------------------------
# Dataset service
# ---------------------------------------------------------------------------

def _datasets_db_path(datasets_dir: str = DATASETS_DIR) -> str:
    return os.path.join(datasets_dir, DATASETS_DB_NAME)


def _connect_datasets_db(datasets_dir: str = DATASETS_DIR) -> sqlite3.Connection:
    os.makedirs(datasets_dir, exist_ok=True)
    conn = sqlite3.connect(_datasets_db_path(datasets_dir))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    _init_datasets_db(conn)
    return conn


@contextmanager
def _datasets_db(datasets_dir: str = DATASETS_DIR):
    conn = _connect_datasets_db(datasets_dir)
    try:
        yield conn
    finally:
        conn.close()


def _init_datasets_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS dataset_fields (
            dataset_id TEXT NOT NULL,
            field_id TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            type TEXT NOT NULL DEFAULT '',
            region TEXT NOT NULL,
            delay INTEGER NOT NULL,
            universe TEXT NOT NULL,
            coverage REAL,
            user_count INTEGER NOT NULL DEFAULT 0,
            alpha_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (dataset_id, field_id, region, delay, universe)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS refresh_runs (
            id TEXT PRIMARY KEY,
            instrument_type TEXT NOT NULL,
            region TEXT NOT NULL,
            delay INTEGER NOT NULL,
            universes_json TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            status TEXT NOT NULL,
            error TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_dataset_fields_scope_dataset
        ON dataset_fields(region, delay, universe, dataset_id)
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_dataset_fields_search
        ON dataset_fields(field_id, description)
        """
    )
    conn.execute("""CREATE TABLE IF NOT EXISTS scope_refresh (
        region TEXT, delay INTEGER, universe TEXT, full_at TEXT, partial_at TEXT,
        PRIMARY KEY(region, delay, universe))""")
    conn.commit()


def _normal_dataset_scope(region: Optional[str], delay: Optional[int]) -> Tuple[str, int]:
    opt = dict(DEFAULT_DATA_FIELD_OPTION)
    return (region or str(opt["region"])).upper(), int(delay if delay is not None else opt["delay"])


def _dataset_scope_where(
    region: Optional[str],
    delay: Optional[int],
    universe: Optional[str] = None,
) -> Tuple[str, List[Any]]:
    region_value, delay_value = _normal_dataset_scope(region, delay)
    clauses = ["region = ?", "delay = ?"]
    params: List[Any] = [region_value, delay_value]
    if universe:
        clauses.append("universe = ?")
        params.append(universe)
    return " AND ".join(clauses), params


def _field_to_db_row(dataset_id: str, field: dict, updated_at: str) -> Tuple[Any, ...]:
    return (
        dataset_id,
        field.get("id", ""),
        field.get("description", ""),
        field.get("type", ""),
        field.get("region", ""),
        int(field.get("delay", 0)),
        field.get("universe", ""),
        field.get("coverage"),
        int(field.get("userCount") or 0),
        int(field.get("alphaCount") or 0),
        updated_at,
    )


def _db_row_to_dataset_record(row: sqlite3.Row) -> dict:
    return {
        "Field": row["field_id"],
        "Description": row["description"],
        "Type": row["type"],
        "Region": row["region"],
        "Delay": row["delay"],
        "Universe": row["universe"],
        "Coverage": _format_coverage(row["coverage"]),
        "Users": row["user_count"],
        "Alphas": row["alpha_count"],
    }


def _legacy_dataset_ids(datasets_dir: str) -> List[str]:
    return sorted(p.name.removesuffix("_fields_formatted.csv")
                  for p in Path(datasets_dir).glob("*_fields_formatted.csv") if p.is_file())


def _legacy_datasets_list(datasets_dir: str = DATASETS_DIR, region: Optional[str] = None,
                          delay: Optional[int] = None, universe: Optional[str] = None) -> List[dict]:
    out = []
    scoped = any(value is not None for value in (region, delay, universe))
    for ds_id in _legacy_dataset_ids(datasets_dir):
        path = Path(datasets_dir, f"{ds_id}_fields_formatted.csv")
        try:
            if scoped:
                df = _legacy_datasets_show(ds_id, datasets_dir, region, delay, universe)
                if df is None:
                    continue
                rows = len(df)
            else:
                with path.open(encoding="utf-8-sig", newline="") as fh:
                    rows = sum(1 for row in csv.reader(fh) if row) - 1
        except (OSError, ValueError, csv.Error):
            if scoped:
                continue
            rows = -1
        out.append({"dataset_id": ds_id, "file": path.name, "rows": rows, "size_bytes": path.stat().st_size})
    return out


@contextmanager
def _dataset_reader(datasets_dir: str):
    """Use CSV until SQLite has data or a committed refresh, even one with zero rows."""
    if not os.path.exists(_datasets_db_path(datasets_dir)):
        yield None
        return
    with _datasets_db(datasets_dir) as conn:
        ready = conn.execute("""
            SELECT EXISTS(SELECT 1 FROM dataset_fields)
                OR EXISTS(SELECT 1 FROM refresh_runs WHERE status = 'ok')
                OR EXISTS(SELECT 1 FROM scope_refresh WHERE full_at IS NOT NULL OR partial_at IS NOT NULL)
        """).fetchone()[0]
        yield conn if ready else None


def datasets_list(
    datasets_dir: str = DATASETS_DIR,
    region: Optional[str] = None,
    delay: Optional[int] = None,
    universe: Optional[str] = None,
) -> List[dict]:
    """List available local dataset metadata from the SQLite cache."""
    db_path = _datasets_db_path(datasets_dir)
    with _dataset_reader(datasets_dir) as conn:
        if conn is None:
            return _legacy_datasets_list(datasets_dir, region, delay, universe)
        where, params = _dataset_scope_where(region, delay, universe)
        rows = conn.execute(
            f"""
            SELECT
                dataset_id,
                COUNT(*) AS rows,
                COUNT(DISTINCT field_id) AS fields,
                GROUP_CONCAT(DISTINCT universe) AS universes,
                MAX(updated_at) AS updated_at
            FROM dataset_fields
            WHERE {where}
            GROUP BY dataset_id
            ORDER BY dataset_id
            """,
            params,
        ).fetchall()

    size = os.path.getsize(db_path) if os.path.exists(db_path) else 0
    return [
        {
            "dataset_id": row["dataset_id"],
            "rows": row["rows"],
            "fields": row["fields"],
            "universes": row["universes"] or "",
            "updated_at": row["updated_at"] or "",
            "db": DATASETS_DB_NAME,
            "size_bytes": size,
        }
        for row in rows
    ]


def datasets_scopes(datasets_dir: str = DATASETS_DIR) -> List[dict]:
    """Preserve region/delay totals and separately report per-universe completeness."""
    with _dataset_reader(datasets_dir) as conn:
        if conn is None:
            files = _legacy_datasets_list(datasets_dir)
            if not files:
                return []
            return [dict(region=None, delay=None, universes="", datasets=len(files), fields=None,
                         rows=sum(max(0, f["rows"]) for f in files), updated_at=None,
                         cache_backend="legacy_csv", completeness="unknown", universe_details=[])]
        totals = conn.execute("""
            SELECT region, delay, GROUP_CONCAT(DISTINCT universe) AS universes,
                   COUNT(DISTINCT dataset_id) AS datasets, COUNT(DISTINCT field_id) AS fields,
                   COUNT(*) AS rows, MAX(updated_at) AS updated_at
            FROM dataset_fields GROUP BY region, delay ORDER BY region, delay""")
        scopes = {(r["region"], r["delay"]): dict(r, cache_backend="sqlite", universe_details=[])
                  for r in totals}
        details = conn.execute("""
            WITH scopes AS (
                SELECT region, delay, universe FROM dataset_fields
                UNION SELECT region, delay, universe FROM scope_refresh
            )
            SELECT s.region, s.delay, s.universe, full_at, partial_at,
                   COUNT(DISTINCT dataset_id) AS datasets, COUNT(DISTINCT field_id) AS fields,
                   COUNT(field_id) AS rows, MAX(updated_at) AS updated_at
            FROM scopes s LEFT JOIN dataset_fields USING(region,delay,universe)
            LEFT JOIN scope_refresh USING(region,delay,universe)
            GROUP BY s.region,s.delay,s.universe ORDER BY s.region,s.delay,s.universe""")
        for row in details:
            key = row["region"], row["delay"]
            scope = scopes.setdefault(key, dict(region=key[0], delay=key[1], universes="", datasets=0,
                                                fields=0, rows=0, updated_at=None,
                                                cache_backend="sqlite", universe_details=[]))
            state = "full" if row["full_at"] else "partial" if row["partial_at"] else "unknown"
            scope["universe_details"].append(dict(row, completeness=state))
    return list(scopes.values())


def _ordered_unique(values: List[Any]) -> List[str]:
    out: List[str] = []
    seen = set()
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if not text or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out


def _wait_for_dataset_session_refresh(
    credentials_path: str,
    reason: str,
    *,
    response: Optional[requests.Response] = None,
    progress_cb=None,
    cooldown_key: str = "datasets-auth-refresh",
) -> requests.Session:
    refresh_instruction = (
        "請在 Telegram 使用 /refresh 或執行 python brain_cli.py auth login 重新建立 WQ session；"
        "datasets refresh 會等待刷新完成後繼續。"
    )
    persona_url = extract_persona_url(response) if response is not None else None
    _notify_login_issue(
        reason,
        detail=persona_url or refresh_instruction,
        cooldown_key=cooldown_key,
    )
    if progress_cb:
        progress_cb(f"{reason} Waiting for user-triggered WQ session refresh.")

    last_status_message = None
    while True:
        status = auth_login_status(credentials_path)
        if status.get("status") == "logged_in":
            refreshed = load_persisted_session(credentials_path)
            if refreshed is not None:
                if progress_cb:
                    progress_cb("WQ session refreshed; resuming datasets refresh.")
                return refreshed

        status_message = (
            f"{reason} Waiting for user-triggered WQ session refresh. "
            f"auth_status={status.get('status')} {status.get('message', '')}"
        )
        if status_message != last_status_message:
            if progress_cb:
                progress_cb(status_message)
            last_status_message = status_message
        time.sleep(SIMULATION_AUTH_REFRESH_POLL_SECONDS)


def _dataset_api_request(
    session: requests.Session,
    credentials_path: str,
    method: str,
    url: str,
    *,
    retry_context: str,
    progress_cb=None,
    auth_reason: str,
    cooldown_key: str,
    **kwargs,
) -> Tuple[requests.Session, requests.Response]:
    while True:
        response = _request_with_rate_limit_retry(
            session,
            method,
            url,
            progress_cb=progress_cb,
            retry_context=retry_context,
            **kwargs,
        )
        if response.status_code != 401:
            return session, response
        session = _wait_for_dataset_session_refresh(
            credentials_path,
            auth_reason,
            response=response,
            progress_cb=progress_cb,
            cooldown_key=cooldown_key,
        )


def _discover_data_field_universes(
    session: requests.Session,
    credentials_path: str,
    region: str,
    default_universe: str,
    progress_cb=None,
) -> Tuple[List[str], requests.Session]:
    session, response = _dataset_api_request(
        session,
        credentials_path,
        "options",
        f"{BRAIN_API_BASE}/simulations",
        timeout=20,
        retry_context="simulation options for dataset universes",
        progress_cb=progress_cb,
        auth_reason="Saved session expired while fetching simulation options for datasets refresh.",
        cooldown_key="datasets-options-auth-refresh",
    )
    if response.status_code != 200:
        raise RuntimeError(
            f"OPTIONS /simulations returned HTTP {response.status_code}: "
            f"{response.text[:300]}"
        )
    try:
        schema = response.json()
    except ValueError as exc:
        raise RuntimeError("OPTIONS /simulations did not return JSON.") from exc

    parsed = _parse_simulation_options_schema(schema, region=region)
    if parsed.get("status") != "ok":
        raise RuntimeError(str(parsed.get("message", "Unable to parse simulation options.")))

    region_options = parsed.get("region_options") or {}
    universe_choices = _ordered_unique(region_options.get("universe", []))
    universes = universe_choices or _ordered_unique([default_universe])
    if not universes:
        raise RuntimeError(f"No universe choices found for region {region}.")
    return universes, session


def datasets_refresh(datasets_dir: str = DATASETS_DIR,
                     credentials_path: str = CREDS_PATH,
                     region: Optional[str] = None,
                     delay: Optional[int] = None,
                     universes: Optional[List[str]] = None,
                     dataset_id: Optional[str] = None,
                     max_datasets: Optional[int] = None,
                     progress_cb=None, incremental=False) -> dict:
    """Fetch all dataset field metadata from WQ Brain API and save locally."""
    try:
        session, kind, detail = get_session_for_request(credentials_path)
    except FileNotFoundError:
        return {"status": "error", "message": f"Credentials file not found: {credentials_path}"}
    except Exception as exc:
        return {"status": "error", "message": f"Error preparing session: {exc}"}
    if kind == "persona":
        _notify_login_issue(
            "Dataset refresh requires Persona verification.",
            detail,
            cooldown_key="datasets-persona-required",
        )
        return {"status": "error", "message": f"Persona verification required: {detail}"}
    if kind == "error":
        _notify_login_issue(
            "Dataset refresh failed because login is invalid.",
            detail,
            cooldown_key="datasets-login-invalid",
        )
        return {"status": "error", "message": detail}

    os.makedirs(datasets_dir, exist_ok=True)
    errors    = []
    started_at = datetime.datetime.now(datetime.UTC).isoformat()
    updated_at = started_at

    opt = dict(DEFAULT_DATA_FIELD_OPTION)
    opt["region"] = (region or opt["region"]).upper()
    opt["delay"] = delay if delay is not None else opt["delay"]
    selected_dataset_id = dataset_id.strip() if dataset_id else None
    if max_datasets is not None and max_datasets <= 0:
        return {"status": "error", "message": "--max-datasets must be greater than 0."}
    default_universe = str(opt["universe"])
    target_universes = _ordered_unique(universes or [])
    if not target_universes:
        if progress_cb:
            progress_cb(
                "Fetching official simulation options to discover "
                f"{opt['region']} universe choices."
            )
        try:
            target_universes, session = _discover_data_field_universes(
                session,
                credentials_path,
                str(opt["region"]),
                default_universe,
                progress_cb=progress_cb,
            )
        except Exception as exc:
            return {
                "status": "error",
                "message": f"Error fetching simulation universe choices: {exc}",
            }

    skipped = []
    if incremental and (selected_dataset_id or max_datasets is not None):
        return dict(status="error", message="Incremental refresh requires full universe scopes.")
    # Defer database creation until fetching succeeds.
    if incremental and os.path.exists(_datasets_db_path(datasets_dir)):
        with _datasets_db(datasets_dir) as conn:
            full = {r[0] for r in conn.execute(
                "SELECT universe FROM scope_refresh WHERE region=? AND delay=? AND full_at IS NOT NULL",
                (opt["region"], opt["delay"]))}
        skipped = [u for u in target_universes if u in full]
        target_universes = [u for u in target_universes if u not in full]
        if not target_universes:
            return dict(status="ok", refreshed=[], skipped_universes=skipped, total=0, rows=0,
                        region=opt["region"], delay=opt["delay"], universes=[], partial=False,
                        db=_datasets_db_path(datasets_dir), errors=[])

    dataset_ids_by_universe: Dict[str, List[str]] = {}
    if selected_dataset_id:
        if progress_cb:
            progress_cb(
                f"Refreshing only dataset {selected_dataset_id} "
                f"({opt['region']}/delay={opt['delay']}; "
                f"universes={', '.join(target_universes)})."
            )
        dataset_ids_by_universe = {
            universe: [selected_dataset_id]
            for universe in target_universes
        }
        dataset_ids = [selected_dataset_id]
    else:
        dataset_limit = 50
        if progress_cb:
            progress_cb(
                "Fetching dataset list from WQ data-sets "
                f"({opt['region']}/delay={opt['delay']}; "
                f"universes={', '.join(target_universes)})."
            )

        for universe in target_universes:
            dataset_ids_for_universe: List[str] = []
            offset = 0
            while True:
                params = {
                    **opt,
                    "universe": universe,
                    "limit": dataset_limit,
                    "offset": offset,
                }
                try:
                    session, r = _dataset_api_request(
                        session,
                        credentials_path,
                        "get",
                        DATASETS_API,
                        params=params,
                        timeout=20,
                        progress_cb=progress_cb,
                        retry_context=f"dataset list refresh for {universe}",
                        auth_reason="Saved session expired during dataset list refresh.",
                        cooldown_key=f"datasets-list-auth-refresh-{universe}",
                    )
                    r.raise_for_status()
                    body = r.json()
                except Exception as exc:
                    return {"status": "error", "message": f"Error fetching dataset list for {universe}: {exc}"}

                results = body.get("results", [])
                dataset_ids_for_universe.extend(ds["id"] for ds in results if ds.get("id"))
                if len(results) != min(dataset_limit, body["count"] - offset) or any(
                    not ds.get("id") for ds in results
                ):
                    return dict(status="error", message="Incomplete dataset listing")
                if offset + dataset_limit >= body["count"]:
                    break
                offset += dataset_limit
                time.sleep(1)
            dataset_ids_by_universe[universe] = sorted(set(dataset_ids_for_universe))

        dataset_ids = sorted({ds_id for ids in dataset_ids_by_universe.values() for ds_id in ids})
        if max_datasets is not None:
            dataset_ids = dataset_ids[:max_datasets]
            selected = set(dataset_ids)
            dataset_ids_by_universe = {
                universe: [ds_id for ds_id in ids if ds_id in selected]
                for universe, ids in dataset_ids_by_universe.items()
            }

    field_limit = 50
    if progress_cb:
        progress_cb(
            f"Found {len(dataset_ids)} datasets across {len(target_universes)} universes. "
            "Fetching data fields."
        )

    db_rows: List[Tuple[Any, ...]] = []
    for i, ds_id in enumerate(dataset_ids):
        if progress_cb:
            progress_cb(f"Fetching {ds_id} ({i+1}/{len(dataset_ids)})…")
        try:
            for universe in target_universes:
                if ds_id not in dataset_ids_by_universe.get(universe, []):
                    continue
                offset = 0
                while True:
                    params = {
                        **opt,
                        "universe": universe,
                        "dataset.id": ds_id,
                        "limit": field_limit,
                        "offset": offset,
                    }
                    session, r = _dataset_api_request(
                        session,
                        credentials_path,
                        "get",
                        DATAFIELDS_API,
                        params=params,
                        timeout=20,
                        progress_cb=progress_cb,
                        retry_context=f"data fields refresh for {ds_id}/{universe}",
                        auth_reason=f"Saved session expired while refreshing data fields for {ds_id}.",
                        cooldown_key=f"data-fields-auth-refresh-{ds_id}-{universe}",
                    )
                    r.raise_for_status()
                    body = r.json()
                    results = body.get("results", [])
                    for field in results:
                        field = {
                            **field,
                            "region": field.get("region", str(opt["region"])),
                            "delay": field.get("delay", int(opt["delay"])),
                            "universe": field.get("universe", universe),
                        }
                        db_rows.append(_field_to_db_row(ds_id, field, updated_at))
                    if len(results) != min(field_limit, body["count"] - offset):
                        raise ValueError("Incomplete field listing")
                    if offset + field_limit >= body["count"]:
                        break
                    offset += field_limit
                    time.sleep(1)
        except Exception as exc:
            errors.append(f"{ds_id}: {exc}")

    if errors:
        return {
            "status": "error",
            "message": "One or more datasets failed during refresh; SQLite cache was not updated.",
            "errors": errors,
            "total": len(dataset_ids),
            "region": opt["region"],
            "delay": opt["delay"],
            "universes": target_universes,
        }

    refreshed = sorted({row[0] for row in db_rows})
    run_id = _uuid_mod.uuid4().hex
    finished_at = datetime.datetime.now(datetime.UTC).isoformat()
    placeholders = ",".join("?" for _ in target_universes)
    partial_refresh = bool(selected_dataset_id or max_datasets is not None)
    try:
        with _datasets_db(datasets_dir) as conn:
            conn.execute("BEGIN")
            conn.execute(
                """
                INSERT INTO refresh_runs (
                    id, instrument_type, region, delay, universes_json,
                    started_at, finished_at, status, error
                )
                VALUES (?, ?, ?, ?, ?, ?, NULL, ?, NULL)
                """,
                (
                    run_id,
                    str(opt["instrumentType"]),
                    str(opt["region"]),
                    int(opt["delay"]),
                    json.dumps(target_universes),
                    started_at,
                    "running",
                ),
            )
            if partial_refresh:
                dataset_placeholders = ",".join("?" for _ in dataset_ids)
                if dataset_ids:
                    conn.execute(
                        f"""
                        DELETE FROM dataset_fields
                        WHERE region = ? AND delay = ?
                          AND universe IN ({placeholders})
                          AND dataset_id IN ({dataset_placeholders})
                        """,
                        [
                            str(opt["region"]),
                            int(opt["delay"]),
                            *target_universes,
                            *dataset_ids,
                        ],
                    )
            else:
                conn.execute(
                    f"""
                    DELETE FROM dataset_fields
                    WHERE region = ? AND delay = ? AND universe IN ({placeholders})
                    """,
                    [str(opt["region"]), int(opt["delay"]), *target_universes],
                )
            conn.executemany(
                """
                INSERT INTO dataset_fields (
                    dataset_id, field_id, description, type, region, delay,
                    universe, coverage, user_count, alpha_count, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id, field_id, region, delay, universe)
                DO UPDATE SET
                    description = excluded.description,
                    type = excluded.type,
                    coverage = excluded.coverage,
                    user_count = excluded.user_count,
                    alpha_count = excluded.alpha_count,
                    updated_at = excluded.updated_at
                """,
                db_rows,
            )
            conn.execute(
                """
                UPDATE refresh_runs
                SET finished_at = ?, status = ?
                WHERE id = ?
                """,
                (finished_at, "ok", run_id),
            )
            stamp = "partial_at" if partial_refresh else "full_at"
            conn.executemany(f"""INSERT INTO scope_refresh(region,delay,universe,{stamp}) VALUES(?,?,?,?)
                ON CONFLICT(region,delay,universe) DO UPDATE SET {stamp}=excluded.{stamp}""",
                [(opt["region"], opt["delay"], u, finished_at) for u in target_universes])
            conn.commit()
    except Exception as exc:
        return {
            "status": "error",
            "message": f"Error writing SQLite dataset cache: {exc}",
            "errors": errors,
            "total": len(dataset_ids),
            "region": opt["region"],
            "delay": opt["delay"],
            "universes": target_universes,
        }

    return {
        "status": "ok",
        "refreshed": refreshed,
        "errors": errors,
        "total": len(dataset_ids),
        "rows": len(db_rows),
        "region": opt["region"],
        "delay": opt["delay"],
        "universes": target_universes,
        "partial": partial_refresh,
        "skipped_universes": skipped,
        "db": _datasets_db_path(datasets_dir),
    }


def _legacy_datasets_show(dataset_id: str, datasets_dir: str = DATASETS_DIR,
                          region: Optional[str] = None, delay: Optional[int] = None,
                          universe: Optional[str] = None) -> Optional[pd.DataFrame]:
    """Unscoped reads accept older CSVs. Explicit filters require a matching field."""
    fp = os.path.join(datasets_dir, f"{dataset_id}_fields_formatted.csv")
    if not os.path.exists(fp):
        return None
    df = pd.read_csv(fp)
    for column, wanted in (("Region", region), ("Delay", delay), ("Universe", universe)):
        if wanted is None:
            continue
        if column not in df:
            return None
        if column == "Delay":
            df = df[pd.to_numeric(df[column], errors="coerce") == wanted]
        else:
            df = df[df[column].astype("string").str.strip().str.upper() == wanted.strip().upper()]
        if df.empty:
            return None
    return df


def datasets_show(
    dataset_id: str,
    datasets_dir: str = DATASETS_DIR,
    region: Optional[str] = None,
    delay: Optional[int] = None,
    universe: Optional[str] = None,
) -> Optional[pd.DataFrame]:
    """Return DataFrame of fields for *dataset_id*, or None if not found."""
    with _dataset_reader(datasets_dir) as conn:
        if conn is None:
            return _legacy_datasets_show(dataset_id, datasets_dir, region, delay, universe)
        where, params = _dataset_scope_where(region, delay, universe)
        rows = conn.execute(
            f"""
            SELECT *
            FROM dataset_fields
            WHERE dataset_id = ? AND {where}
            ORDER BY field_id, universe
            """,
            [dataset_id, *params],
        ).fetchall()
    if not rows:
        return None
    return pd.DataFrame([_db_row_to_dataset_record(row) for row in rows], columns=DATASET_FIELD_COLUMNS)


def datasets_search(query: str, datasets_dir: str = DATASETS_DIR,
                    dataset_id: Optional[str] = None,
                    region: Optional[str] = None,
                    delay: Optional[int] = None,
                    universe: Optional[str] = None) -> List[dict]:
    """Simple text search across field names and descriptions."""
    with _dataset_reader(datasets_dir) as conn:
        if conn is not None:
            where, params = _dataset_scope_where(region, delay, universe)
            search = f"%{query.lower()}%"
            extra = ""
            extra_params: List[Any] = []
            if dataset_id:
                extra = " AND dataset_id = ?"
                extra_params.append(dataset_id)
            rows = conn.execute(
                f"""
                SELECT *
                FROM dataset_fields
                WHERE {where}{extra}
                  AND (LOWER(field_id) LIKE ? OR LOWER(description) LIKE ? OR LOWER(dataset_id) LIKE ?)
                ORDER BY dataset_id, field_id, universe
                """,
                [*params, *extra_params, search, search, search],
            ).fetchall()
            return [
                {
                    "dataset_id": row["dataset_id"],
                    "field": row["field_id"],
                    "description": row["description"],
                    "type": row["type"],
                    "region": row["region"],
                    "delay": row["delay"],
                    "universe": row["universe"],
                    "coverage": _format_coverage(row["coverage"]),
                    "users": row["user_count"],
                    "alphas": row["alpha_count"],
                }
                for row in rows
            ]

    results = []
    targets = [dataset_id] if dataset_id else _legacy_dataset_ids(datasets_dir)

    q = query.lower()
    for ds_id in targets:
        df = _legacy_datasets_show(ds_id, datasets_dir, region, delay, universe)
        if df is None:
            continue
        for _, row in df.iterrows():
            field = str(row.get("Field", "")).lower()
            desc  = str(row.get("Description", "")).lower()
            if q in field or q in desc or q in ds_id.lower():
                results.append({
                    "dataset_id":  ds_id,
                    "field":       row.get("Field", ""),
                    "description": row.get("Description", ""),
                    "type":        row.get("Type", ""),
                    "region":      row.get("Region", ""),
                    "delay":       row.get("Delay", ""),
                    "universe":    row.get("Universe", ""),
                    "coverage":    row.get("Coverage", ""),
                    "users":       row.get("Users", ""),
                    "alphas":      row.get("Alphas", ""),
                })
    return results


def datasets_export_fields(dataset_id: str, output_path: str,
                           datasets_dir: str = DATASETS_DIR,
                           region: Optional[str] = None,
                           delay: Optional[int] = None,
                           universe: Optional[str] = None) -> dict:
    """Export dataset fields CSV to *output_path*."""
    df = datasets_show(
        dataset_id,
        datasets_dir,
        region=region,
        delay=delay,
        universe=universe,
    )
    if df is None:
        return {"status": "error", "message": f"Dataset '{dataset_id}' not found locally."}
    df.to_csv(output_path, index=False)
    return {"status": "ok", "rows": len(df), "output": output_path}


# ---------------------------------------------------------------------------
# Operator service
# ---------------------------------------------------------------------------

def operators_list(operators_dir: str = OPERATORS_DIR) -> List[dict]:
    """List locally cached WQ Brain operator metadata."""
    fp = os.path.join(operators_dir, "operators.json")
    if not os.path.exists(fp):
        return []
    try:
        with open(fp, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception:
        return []
    if isinstance(data, dict):
        data = data.get("operators", [])
    if not isinstance(data, list):
        return []
    return [_operator_metadata_row(op) for op in data if isinstance(op, dict)]


def operators_refresh(operators_dir: str = OPERATORS_DIR,
                      credentials_path: str = CREDS_PATH,
                      include_docs: bool = True,
                      progress_cb=None) -> dict:
    """Fetch WQ Brain operator metadata and optional detailed docs."""
    try:
        session, kind, detail = get_session_for_request(credentials_path)
    except FileNotFoundError:
        return {"status": "error", "message": f"Credentials file not found: {credentials_path}"}
    except Exception as exc:
        return {"status": "error", "message": f"Error preparing session: {exc}"}
    if kind == "persona":
        _notify_login_issue(
            "Operator refresh requires Persona verification.",
            detail,
            cooldown_key="operators-persona-required",
        )
        return {"status": "error", "message": f"Persona verification required: {detail}"}
    if kind == "error":
        _notify_login_issue(
            "Operator refresh failed because login is invalid.",
            detail,
            cooldown_key="operators-login-invalid",
        )
        return {"status": "error", "message": detail}

    os.makedirs(operators_dir, exist_ok=True)
    docs_dir = os.path.join(operators_dir, "docs")
    os.makedirs(docs_dir, exist_ok=True)

    if progress_cb:
        progress_cb("Fetching operator list from WQ operators.")
    try:
        response = _request_with_rate_limit_retry(
            session,
            "get",
            OPERATORS_API,
            timeout=20,
            progress_cb=progress_cb,
            retry_context="operator list refresh",
        )
        if response.status_code == 401:
            clear_login_state()
            persona_url = extract_persona_url(response)
            if persona_url:
                _notify_login_issue(
                    "Saved session expired during operator refresh.",
                    persona_url,
                    cooldown_key="operators-persona",
                )
                return {"status": "error", "message": f"Persona verification required: {persona_url}"}
            _notify_login_issue(
                "Saved session expired during operator refresh.",
                "Unauthorized while fetching operators.",
                cooldown_key="operators-unauthorized",
            )
            return {"status": "error", "message": "Unauthorized while fetching operators."}
        response.raise_for_status()
        body = response.json()
    except Exception as exc:
        return {"status": "error", "message": f"Error fetching operators: {exc}"}

    if not isinstance(body, list):
        return {"status": "error", "message": "Unexpected operators response shape."}

    operators = sorted(
        (_operator_metadata_row(op) for op in body if isinstance(op, dict)),
        key=lambda item: item.get("name", ""),
    )
    list_path = os.path.join(operators_dir, "operators.json")
    with open(list_path, "w", encoding="utf-8") as fh:
        json.dump(operators, fh, ensure_ascii=False, indent=2)

    docs_refreshed = []
    errors = []
    if include_docs:
        for i, op in enumerate(operators):
            name = op.get("name", "")
            doc_path = op.get("documentation")
            if not name or not doc_path:
                continue
            if progress_cb:
                progress_cb(f"Fetching operator doc {name} ({i+1}/{len(operators)})…")
            try:
                doc_response = _request_with_rate_limit_retry(
                    session,
                    "get",
                    urljoin(BRAIN_API_BASE, doc_path),
                    timeout=20,
                    progress_cb=progress_cb,
                    retry_context=f"operator doc refresh for {name}",
                )
                if doc_response.status_code == 401:
                    clear_login_state()
                    return {"status": "error", "message": "Unauthorized while fetching operator docs."}
                doc_response.raise_for_status()
                doc_body = doc_response.json()
                with open(os.path.join(docs_dir, f"{_sanitize_filename(name)}.json"), "w", encoding="utf-8") as fh:
                    json.dump(doc_body, fh, ensure_ascii=False, indent=2)
                docs_refreshed.append(name)
            except Exception as exc:
                errors.append(f"{name}: {exc}")

    return {
        "status": "ok",
        "total": len(operators),
        "output": list_path,
        "docs_refreshed": docs_refreshed,
        "docs_total": len(docs_refreshed),
        "errors": errors,
    }


def operators_show(name: str, operators_dir: str = OPERATORS_DIR,
                   include_doc: bool = True) -> Optional[dict]:
    """Return one cached operator by name."""
    for op in operators_list(operators_dir):
        if op.get("name") == name:
            result = dict(op)
            if include_doc:
                doc_file = os.path.join(operators_dir, "docs", f"{_sanitize_filename(name)}.json")
                if os.path.exists(doc_file):
                    try:
                        with open(doc_file, "r", encoding="utf-8") as fh:
                            result["doc"] = json.load(fh)
                    except Exception:
                        result["doc"] = None
            return result
    return None


def operators_search(query: str, operators_dir: str = OPERATORS_DIR,
                     category: Optional[str] = None) -> List[dict]:
    """Search cached operator names, definitions, descriptions, and metadata."""
    q = query.lower()
    results = []
    for op in operators_list(operators_dir):
        if category and str(op.get("category", "")).lower() != category.lower():
            continue
        haystack = " ".join([
            str(op.get("name", "")),
            str(op.get("category", "")),
            str(op.get("definition", "")),
            str(op.get("description", "")),
            str(op.get("level", "")),
            " ".join(str(s) for s in op.get("scope", [])),
        ]).lower()
        if q in haystack:
            results.append(op)
    return results


# ---------------------------------------------------------------------------
# Template service
# ---------------------------------------------------------------------------

DEFAULT_TEMPLATES = {
    "[Default] Basic ts_rank": {
        "code": "ts_rank({field}, 126)",
        "description": "Time-series rank over 126 days",
    },
    "[Default] Basic rank": {
        "code": "rank({field})",
        "description": "Cross-sectional rank",
    },
    "[Default] Basic zscore": {
        "code": "zscore({field})",
        "description": "Standardized score",
    },
    "[Default] Industry comparison": {
        "code": "group_rank({field}, industry)",
        "description": "Rank within industry",
    },
    "[Default] Complex momentum": {
        "code": "ts_rank(ts_delta({field}, 5) / ts_delay({field}, 5), 21)",
        "description": "21-day rank of 5-day rate of change",
    },
}


def templates_list(templates_dir: str = TEMPLATES_DIR) -> List[dict]:
    """List all templates (defaults + saved)."""
    out = []
    for name, data in DEFAULT_TEMPLATES.items():
        out.append({"name": name, "description": data["description"],
                    "source": "default", "file": None})
    if os.path.isdir(templates_dir):
        for fn in sorted(os.listdir(templates_dir)):
            if fn.endswith(".json"):
                fp = os.path.join(templates_dir, fn)
                try:
                    with open(fp, "r", encoding="utf-8") as fh:
                        t = json.load(fh)
                    if "name" in t and "code" in t:
                        out.append({"name": t["name"],
                                    "description": t.get("description", ""),
                                    "source": "custom", "file": fn})
                except Exception:
                    pass
    return out


def templates_show(name: str, templates_dir: str = TEMPLATES_DIR) -> Optional[dict]:
    """Return template data dict for *name* (default or custom)."""
    if name in DEFAULT_TEMPLATES:
        d = dict(DEFAULT_TEMPLATES[name])
        d["name"] = name
        d["source"] = "default"
        return d
    if os.path.isdir(templates_dir):
        for fn in os.listdir(templates_dir):
            if fn.endswith(".json"):
                fp = os.path.join(templates_dir, fn)
                try:
                    with open(fp, "r", encoding="utf-8") as fh:
                        t = json.load(fh)
                    if t.get("name") == name:
                        t["source"] = "custom"
                        t["file"]   = fn
                        return t
                except Exception:
                    pass
    return None


def templates_save(name: str, code: str, description: str = "",
                   templates_dir: str = TEMPLATES_DIR) -> dict:
    """Save or update a custom template. Returns dict with path info."""
    if name in DEFAULT_TEMPLATES:
        return {"status": "error", "message": "Cannot overwrite a default template."}
    os.makedirs(templates_dir, exist_ok=True)
    # Check if it already exists (update)
    if os.path.isdir(templates_dir):
        for fn in os.listdir(templates_dir):
            if fn.endswith(".json"):
                fp = os.path.join(templates_dir, fn)
                try:
                    with open(fp, "r", encoding="utf-8") as fh:
                        t = json.load(fh)
                    if t.get("name") == name:
                        t["code"]        = code
                        t["description"] = description
                        t["updated_at"]  = datetime.datetime.now().isoformat()
                        with open(fp, "w", encoding="utf-8") as fh:
                            json.dump(t, fh, ensure_ascii=False, indent=2)
                        return {"status": "updated", "name": name, "file": fn}
                except Exception:
                    pass
    # New template
    ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    fn   = f"{_sanitize_filename(name)}_{ts}.json"
    fp   = os.path.join(templates_dir, fn)
    data = {
        "name":        name,
        "code":        code,
        "description": description,
        "created_at":  datetime.datetime.now().isoformat(),
    }
    with open(fp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
    return {"status": "created", "name": name, "file": fn}


def templates_delete(name: str, templates_dir: str = TEMPLATES_DIR) -> dict:
    """Delete a custom template by name."""
    if name in DEFAULT_TEMPLATES:
        return {"status": "error", "message": "Cannot delete a default template."}
    if os.path.isdir(templates_dir):
        for fn in os.listdir(templates_dir):
            if fn.endswith(".json"):
                fp = os.path.join(templates_dir, fn)
                try:
                    with open(fp, "r", encoding="utf-8") as fh:
                        t = json.load(fh)
                    if t.get("name") == name:
                        os.remove(fp)
                        return {"status": "deleted", "name": name, "file": fn}
                except Exception:
                    pass
    return {"status": "error", "message": f"Template '{name}' not found."}


def templates_placeholders(name: str, templates_dir: str = TEMPLATES_DIR) -> dict:
    """List {placeholder} names found in a template."""
    t = templates_show(name, templates_dir)
    if t is None:
        return {"status": "error", "message": f"Template '{name}' not found."}
    placeholders = list(dict.fromkeys(re.findall(r'\{(\w+)\}', t["code"])))
    return {"name": name, "placeholders": placeholders}


# ---------------------------------------------------------------------------
# Generate service
# ---------------------------------------------------------------------------

def _eliminate_dead_code(code: str) -> str:
    """Remove demonstrably unreachable variable assignments from alpha code."""
    _assign_pat = re.compile(r'^\s*([A-Za-z_]\w*)\s*=(?!=)\s*(.+)$')
    _ident_pat  = re.compile(r'\b([A-Za-z_]\w*)\b')

    lines      = code.split('\n')
    stripped   = [(i, ln.rstrip()) for i, ln in enumerate(lines)]
    non_empty  = [(i, ln) for i, ln in stripped if ln.strip()]

    if not non_empty:
        return code

    assignments: dict = {}
    for orig_idx, ln in non_empty:
        # A line can be removed only when it contains one complete statement.
        if ";" in ln.removesuffix(";") or not _balanced_delimiters(ln)["ok"]:
            return code
        m = _assign_pat.match(ln)
        if m:
            if m.group(1) in assignments:
                return code
            assignments[m.group(1)] = (orig_idx, ln)

    if not assignments:
        return code

    def refs(text: str) -> set:
        return set(_ident_pat.findall(text))

    used_vars: set = set()
    has_output_expr = False
    for _, ln in non_empty:
        if not _assign_pat.match(ln):
            used_vars |= refs(ln)
            has_output_expr = True

    if not has_output_expr and non_empty:
        last_m = _assign_pat.match(non_empty[-1][1])
        if last_m:
            used_vars.add(last_m.group(1))

    changed = True
    while changed:
        changed = False
        for var, (_, ln) in assignments.items():
            if var in used_vars:
                m = _assign_pat.match(ln)
                if m:
                    new = refs(m.group(2)) - {var}
                    before = len(used_vars)
                    used_vars |= new
                    if len(used_vars) > before:
                        changed = True

    dead_indices = {
        orig_idx for var, (orig_idx, _) in assignments.items() if var not in used_vars
    }
    if not dead_indices:
        return code
    return '\n'.join(ln for i, ln in enumerate(lines) if i not in dead_indices)


def generate_preview(template: str, pools: Dict[str, List[str]],
                     limit: int = 20, eliminate_dead: bool = True) -> List[dict]:
    """
    Generate strategy previews from a template + placeholder value pools.

    Returns list of dicts with keys: code, candidate (placeholder map), index.
    """
    placeholders = list(dict.fromkeys(re.findall(r'\{(\w+)\}', template)))
    active       = [p for p in placeholders if p in pools]
    if not active:
        # Template has no active placeholders — render as-is
        code = _eliminate_dead_code(template) if eliminate_dead else template
        return [{"index": 0, "code": code, "candidate": {}}]

    all_combos = list(itertools.product(*[pools[p] for p in active]))
    if len(all_combos) > limit:
        import random
        all_combos = random.sample(all_combos, limit)

    results = []
    for i, combo in enumerate(all_combos):
        candidate = dict(zip(active, combo))
        code      = template
        for k, v in candidate.items():
            code = code.replace(f'{{{k}}}', str(v))
        if eliminate_dead:
            code = _eliminate_dead_code(code)
        results.append({"index": i, "code": code, "candidate": candidate})
    return results


def generate_file(strategies: List[dict], output_path: str,
                  sim_params: Optional[dict] = None) -> dict:
    """
    Write a list of strategy dicts to a Python file in parameters.py format.

    Each strategy dict should have at least a ``code`` key.  Additional keys
    become simulation parameters (decay, delay, etc.).
    """
    defaults = {
        "decay": 4, "delay": 1, "neutralization": "SUBINDUSTRY",
        "region": "USA", "truncation": 0.08, "universe": "TOP3000",
    }
    if sim_params:
        defaults.update(sim_params)

    lines = ["# Auto-generated by brain_cli generate file\n",
             "DATA = [\n"]
    for s in strategies:
        entry = {k: v for k, v in defaults.items()}
        entry["code"] = s.get("code", "")
        for k in PARAM_COLUMNS:
            if k in s and k != "code":
                entry[k] = s[k]
        lines.append(f"    {json.dumps(entry, ensure_ascii=False)},\n")
    lines.append("]\n")

    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as fh:
        fh.writelines(lines)
    return {"status": "ok", "strategies": len(strategies), "output": output_path}


# ---------------------------------------------------------------------------
# Backtest service
# ---------------------------------------------------------------------------

def backtest_list(data_dir: str = DATA_DIR) -> List[dict]:
    """List backtest CSV files in *data_dir*."""
    out = []
    if not os.path.isdir(data_dir):
        return out
    for fn in sorted(os.listdir(data_dir)):
        if fn.endswith(".csv") and fn not in ("_header1.csv", "_header2.csv"):
            fp = os.path.join(data_dir, fn)
            sz = os.path.getsize(fp)
            try:
                # Match backtest_load's CSV parsing without keeping the full file in memory.
                with pd.read_csv(fp, encoding="utf-8-sig", chunksize=10_000) as chunks:
                    rows = sum(len(chunk) for chunk in chunks)
            except pd.errors.EmptyDataError:
                rows = 0
            except (OSError, ValueError):
                rows = -1
            out.append({"file": fn, "path": fp, "rows": rows, "size_bytes": sz})
    return out


def backtest_load(filename: str, data_dir: str = DATA_DIR) -> Optional[pd.DataFrame]:
    """Load a backtest CSV and return a DataFrame."""
    fp = filename if os.path.isabs(filename) else os.path.join(data_dir, filename)
    if not os.path.exists(fp):
        return None
    try:
        df = pd.read_csv(fp, encoding="utf-8-sig")
        return df
    except Exception:
        return None


def backtest_show(filename: str, limit: int = 50,
                  data_dir: str = DATA_DIR) -> Optional[dict]:
    """Return summary + first *limit* rows of a backtest file."""
    df = backtest_load(filename, data_dir)
    if df is None:
        return None
    numeric_cols = df.select_dtypes(include="number").columns.tolist()
    summary = {}
    for col in numeric_cols:
        summary[col] = {
            "mean":  round(float(df[col].mean()), 4),
            "min":   round(float(df[col].min()),  4),
            "max":   round(float(df[col].max()),  4),
        }
    if "passed" in df.columns:
        summary["pass_rate"] = round(df["passed"].apply(_row_passed_bool).mean(), 4)

    return {
        "file":    filename,
        "rows":    len(df),
        "columns": df.columns.tolist(),
        "summary": summary,
        "head":    df.head(limit).to_dict(orient="records"),
    }


def backtest_filter(filename: str,
                    sharpe_min:   Optional[float] = None,
                    fitness_min:  Optional[float] = None,
                    passed_only:  bool = False,
                    universe:     Optional[str] = None,
                    neutralization: Optional[str] = None,
                    data_dir:     str = DATA_DIR) -> Optional[pd.DataFrame]:
    """Filter a backtest DataFrame by common criteria."""
    df = backtest_load(filename, data_dir)
    if df is None:
        return None
    if sharpe_min is not None and "sharpe" in df.columns:
        df = df[pd.to_numeric(df["sharpe"], errors="coerce") >= sharpe_min]
    if fitness_min is not None and "fitness" in df.columns:
        df = df[pd.to_numeric(df["fitness"], errors="coerce") >= fitness_min]
    if passed_only and "passed" in df.columns:
        df = df[df["passed"].apply(_row_passed_bool)]
    if universe and "universe" in df.columns:
        df = df[df["universe"].astype(str).str.upper() == universe.upper()]
    if neutralization and "neutralization" in df.columns:
        df = df[df["neutralization"].astype(str).str.upper() == neutralization.upper()]
    return df.reset_index(drop=True)


def _compute_composite_score(row: dict,
                              sharpe_weight:    float = 0.40,
                              fitness_weight:   float = 0.30,
                              subsharpe_weight: float = 0.20,
                              turnover_weight:  float = 0.10) -> float:
    """Compute the composite score for one backtest row."""
    def _f(key: str, default: float = 0.0) -> float:
        try:
            return float(row.get(key, default))
        except (ValueError, TypeError):
            return float(default)

    sharpe    = _f("sharpe")
    fitness   = _f("fitness")
    subsharpe = _f("subsharpe")
    turnover  = _f("turnover", 50.0)
    passed    = _row_passed_bool(row.get("passed", ""))

    sharpe_score    = max(0.0, sharpe)    / 2.0
    fitness_score   = max(0.0, fitness)
    subsharpe_score = max(0.0, subsharpe) / 1.5
    turnover_score  = max(0.0, 1.0 - abs(turnover - 10.0) / 30.0)

    score = (sharpe_weight    * sharpe_score
           + fitness_weight   * fitness_score
           + subsharpe_weight * subsharpe_score
           + turnover_weight  * turnover_score)
    if passed:
        score *= 1.10
    return round(score, 6)


def backtest_score(filename: str, top_n: int = 0,
                   data_dir: str = DATA_DIR) -> Optional[pd.DataFrame]:
    """Add composite_score column to a backtest DataFrame, sorted descending."""
    df = backtest_load(filename, data_dir)
    if df is None:
        return None
    df["composite_score"] = df.apply(lambda r: _compute_composite_score(r.to_dict()), axis=1)
    df = df.sort_values("composite_score", ascending=False, kind="stable").reset_index(drop=True)
    if top_n > 0:
        df = df.head(top_n)
    return df


def backtest_diversity_filter(filename: str, top_n: int = 20,
                               min_hamming: float = 0.5,
                               data_dir: str = DATA_DIR) -> Optional[pd.DataFrame]:
    """
    Return up to *top_n* rows that are diverse in code content.

    Uses Jaccard similarity on code tokens to filter near-duplicates.
    Rows are first sorted by composite_score so the best are kept.
    """
    df = backtest_score(filename, data_dir=data_dir)
    if df is None:
        return df
    if top_n <= 0 or "code" not in df.columns:
        return df.head(max(0, top_n))

    def _tokenset(code: str) -> set:
        return set(re.findall(r'\b\w+\b', str(code).lower()))

    def _jaccard(s1: set, s2: set) -> float:
        if not s1 and not s2:
            return 1.0
        return len(s1 & s2) / len(s1 | s2)

    selected = []
    tok_sets: List[set] = []
    for _, row in df.iterrows():
        ts = _tokenset(row.get("code", ""))
        if all(_jaccard(ts, s) < (1.0 - min_hamming) for s in tok_sets):
            selected.append(row)
            tok_sets.append(ts)
            if len(selected) >= top_n:
                break

    return pd.DataFrame(selected).reset_index(drop=True)


def backtest_export(filename: str, output_path: str,
                    format: str = "csv",
                    data_dir: str = DATA_DIR) -> dict:
    """Export backtest data to a file."""
    if not output_path or not str(output_path).strip():
        return {"status": "error", "message": "An output file path is required."}
    df = backtest_load(filename, data_dir)
    if df is None:
        return {"status": "error", "message": f"File '{filename}' not found."}
    if format == "json":
        df.to_json(output_path, orient="records", force_ascii=False, indent=2)
    else:
        df.to_csv(output_path, index=False)
    return {"status": "ok", "rows": len(df), "output": output_path}


# ---------------------------------------------------------------------------
# CLI WQ Session
# ---------------------------------------------------------------------------

class _StopFlag:
    def __init__(self, job_id: Optional[str] = None, owner_job_id: Optional[str] = None):
        self._ids = tuple(uid for uid in (job_id, owner_job_id) if uid)
        self.stop_requested = False

    def check(self):
        if any(JobStore.is_stop_requested(uid) for uid in self._ids):
            self.stop_requested = True
        return self.stop_requested


class CLISimulationSession(BrainSession):
    """Run simulations, write CSV results and update job state."""

    def __init__(self, credentials_path: str = CREDS_PATH,
                 existing_session: Optional[requests.Session] = None,
                 job_id: Optional[str] = None,
                 output_csv: Optional[str] = None,
                 progress_cb=None, *, stop_flag: Optional[_StopFlag] = None):
        super().__init__()
        self._job_id     = job_id
        self._credentials_path = credentials_path
        self._stop_flag  = stop_flag or _StopFlag(job_id)
        self._progress_cb = progress_cb
        self._quota_lock = Lock()
        self._submit_lock = Lock()
        self._auth_refresh_lock = Lock()
        self._simulation_quota: Optional[dict] = None
        self._last_simulation_submit_at: Optional[float] = None
        self._csv_file   = output_csv or os.path.join(
            DATA_DIR, f"{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        )
        self._log_file   = self._csv_file.replace(".csv", ".log")
        self.login_expired = False
        self._load_latest_simulation_quota()

        if existing_session is not None:
            self.__dict__.update({k: v for k, v in existing_session.__dict__.items()
                                   if not k.startswith("_") or k in ("_cookies",)})
            self.cookies = requests.cookies.cookiejar_from_dict(
                requests.utils.dict_from_cookiejar(existing_session.cookies))
            self.headers = existing_session.headers.copy()
            self.auth    = getattr(existing_session, "auth", None)
        elif not self._stop_flag.check():
            self._login(credentials_path)

    def _login(self, credentials_path: str):
        try:
            session, kind, detail = get_session_for_request(credentials_path)
            if kind is None and session is not None:
                self.__dict__.update({k: v for k, v in session.__dict__.items()
                                       if not k.startswith("_") or k in ("_cookies",)})
                self.cookies = requests.cookies.cookiejar_from_dict(
                    requests.utils.dict_from_cookiejar(session.cookies))
                self.headers = session.headers.copy()
                self.auth = getattr(session, "auth", None)
                return
            if kind == "persona":
                self._emit(f"Persona verification required: {detail}")
                if self._wait_for_session_refresh(
                    "CLI simulation requires Persona verification.",
                    session=session,
                    persona_url=detail,
                    cooldown_key="cli-sim-persona-required",
                ):
                    return
            else:
                _notify_login_issue(
                    "CLI simulation login failed.",
                    detail or "Login failed.",
                    cooldown_key="cli-sim-login-failed",
                )
                self._emit(f"Login failed: {detail}")
            self.login_expired = True
        except Exception as exc:
            _notify_login_issue(
                "CLI simulation login errored.",
                str(exc),
                cooldown_key="cli-sim-login-error",
            )
            self._emit(f"Login error: {exc}")
            self.login_expired = True

    def _emit(self, msg: str):
        if self._progress_cb:
            self._progress_cb(msg)
        else:
            print(f"[simulate] {msg}", file=sys.stderr)

    def _adopt_session(self, session: requests.Session):
        self.__dict__.update({k: v for k, v in session.__dict__.items()
                               if not k.startswith("_") or k in ("_cookies",)})
        self.cookies = requests.cookies.cookiejar_from_dict(
            requests.utils.dict_from_cookiejar(session.cookies))
        self.headers = session.headers.copy()
        self.auth = getattr(session, "auth", None)

    def _wait_for_session_refresh(self, reason: str, response: Optional[requests.Response] = None,
                                  *, cooldown_key: str = "cli-sim-auth-refresh",
                                  session: Optional[requests.Session] = None,
                                  persona_url: Optional[str] = None) -> bool:
        """
        Pause this running job on auth expiry until the user refreshes the saved WQ session.
        Returns True after a valid refreshed session is adopted, False if the job is stopped.
        """
        with self._auth_refresh_lock:
            if self._stop_flag.check():
                return False

            refresh_instruction = "請在 Telegram 使用 /refresh 重新建立 WQ session；worker 會等待刷新完成後繼續。"
            _notify_login_issue(
                reason,
                detail=refresh_instruction,
                cooldown_key=cooldown_key,
            )

            message = f"{reason} Waiting for user-triggered WQ session refresh."
            self._emit(message)
            if self._job_id:
                JobStore.update(
                    self._job_id,
                    progress_message=message,
                    auth_waiting=True,
                    auth_waiting_since=_now_iso(),
                    auth_refresh_reason=reason,
                    auth_refresh_status="waiting_for_user_refresh",
                    auth_refresh_persona_url=None,
                )

            last_status_message = None
            while not self._stop_flag.check():
                status = auth_login_status(self._credentials_path)
                if self._stop_flag.check():
                    return False
                if status.get("status") == "logged_in":
                    refreshed = load_persisted_session(self._credentials_path)
                    if refreshed is not None:
                        self._adopt_session(refreshed)
                        resume_message = "WQ session refreshed; resuming simulation job."
                        self._emit(resume_message)
                        if self._job_id:
                            JobStore.update(
                                self._job_id,
                                progress_message=resume_message,
                                auth_waiting=False,
                                auth_refresh_status="logged_in",
                            )
                        return not self._stop_flag.check()
                status_message = (
                    f"{reason} Waiting for user-triggered WQ session refresh. "
                    f"auth_status={status.get('status')} {status.get('message', '')}"
                )
                if status_message != last_status_message:
                    self._emit(status_message)
                    if self._job_id:
                        JobStore.update(
                            self._job_id,
                            progress_message=status_message,
                            auth_refresh_status=status.get("status"),
                        )
                    last_status_message = status_message
                time.sleep(SIMULATION_AUTH_REFRESH_POLL_SECONDS)

            return False

    def _set_item_state(self, row_uuid: str, alpha: str, **updates):
        if not self._job_id:
            return

        def _mutate(job):
            if updates.get("simulation_url") or updates.get("alpha_id"):
                _check_reference(job, row_uuid, updates)
            items = list(job.get("simulation_items", []))
            for item in items:
                if item.get("uuid") == row_uuid:
                    item.update(updates)
                    break
            else:
                item = {"uuid": row_uuid, "alpha": alpha}
                item.update(updates)
                items.append(item)
            item.setdefault("alpha", alpha)
            job["simulation_items"] = items

        JobStore.mutate(self._job_id, _mutate)

    def _record_poll_state(
        self,
        row_uuid: str,
        alpha: str,
        *,
        simulation_url: Optional[str] = None,
        http_status: Optional[int] = None,
        simulation_status: Optional[str] = None,
        progress: Any = None,
        alpha_id: Optional[str] = None,
        state: Optional[str] = None,
        error: Optional[str] = None,
        active_runtime_seconds: Optional[float] = None,
        active_timeout_seconds: Optional[int] = None,
        active_timer_state: Optional[str] = None,
    ):
        updates = {"last_poll_at": _now_iso(), "stage": "poll", "next_retry_at": None,
                   "retryable": False, "error_code": None}
        if simulation_url:
            updates["simulation_url"] = simulation_url
        if http_status is not None:
            updates["http_status"] = http_status
            updates["last_poll_status"] = http_status
        if simulation_status:
            updates["simulation_status"] = simulation_status
        if progress is not None:
            updates["last_progress"] = progress
        if alpha_id:
            updates["alpha_id"] = alpha_id
        if state:
            updates["state"] = state
        if error:
            updates["error"] = error
        if active_runtime_seconds is not None:
            updates["active_runtime_seconds"] = round(float(active_runtime_seconds), 3)
        if active_timeout_seconds is not None:
            updates["active_timeout_seconds"] = int(active_timeout_seconds)
        if active_timer_state:
            updates["active_timer_state"] = active_timer_state
        self._set_item_state(row_uuid, alpha, **updates)

    def _simulation_item_state(self, row_uuid: str) -> dict:
        if not self._job_id:
            return {}
        job = JobStore.get(self._job_id) or {}
        for item in job.get("simulation_items", []):
            if item.get("uuid") == row_uuid:
                return dict(item)
        return {}

    def _result_with_state(self, row_uuid: str, result: dict) -> dict:
        item = self._simulation_item_state(row_uuid)
        for key in (
            "simulation_url",
            "last_poll_status",
            "last_progress",
            "last_poll_at",
            "alpha_id",
            "active_runtime_seconds",
            "active_timeout_seconds",
            "active_timer_state",
        ):
            if key in item and key not in result:
                result[key] = item[key]
        return result

    def _load_latest_simulation_quota(self):
        try:
            jobs = JobStore.list_jobs("simulate")
        except Exception:
            return
        jobs.sort(key=lambda job: str(job.get("updated_at", "")), reverse=True)
        for job in jobs:
            quota = job.get("simulation_quota")
            if isinstance(quota, dict):
                with self._quota_lock:
                    self._simulation_quota = quota
                return

    def _record_simulation_quota(self, response: requests.Response) -> Optional[dict]:
        quota = _simulation_rate_limit_from_headers(response.headers)
        if quota is None:
            return None
        with self._quota_lock:
            self._simulation_quota = quota
        if self._job_id:
            JobStore.update(self._job_id, simulation_quota=quota)
        return quota

    def _quota_wait_seconds(self) -> int:
        with self._quota_lock:
            quota = dict(self._simulation_quota or {})
        if quota.get("remaining") != 0:
            return 0
        reset_at_seconds = _seconds_until_iso(quota.get("reset_at"))
        if reset_at_seconds is not None:
            return reset_at_seconds
        reset_seconds = quota.get("reset_seconds")
        if isinstance(reset_seconds, int):
            return max(reset_seconds, 0)
        return 0

    def _wait_for_simulation_quota(self) -> bool:
        wait_seconds = self._quota_wait_seconds()
        if wait_seconds <= 0:
            return True

        message = f"Simulation daily limit reached; waiting {wait_seconds}s for reset."
        self._emit(message)
        if self._job_id:
            JobStore.update(self._job_id, progress_message=message)

        deadline = time.monotonic() + wait_seconds
        while True:
            if self._stop_flag.check():
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            time.sleep(min(30, remaining))

    def _wait_for_submit_pace_locked(self) -> bool:
        if self._last_simulation_submit_at is None:
            return True

        elapsed = time.monotonic() - self._last_simulation_submit_at
        wait_seconds = SIMULATION_SUBMIT_INTERVAL_SECONDS - elapsed
        if wait_seconds <= 0:
            return True

        message = f"Waiting {wait_seconds:.1f}s before next simulation submit."
        self._emit(message)
        if self._job_id:
            JobStore.update(self._job_id, progress_message=message)

        deadline = time.monotonic() + wait_seconds
        while True:
            if self._stop_flag.check():
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return True
            time.sleep(min(1.0, remaining))

    def _alpha_row_from_payload(self, alpha_id: str, simulation: dict, payload: dict) -> list:
        alpha          = simulation.get("code", "").strip()
        delay          = simulation.get("delay", 1)
        universe       = simulation.get("universe", "TOP3000")
        truncation     = simulation.get("truncation", 0.1)
        region         = simulation.get("region", "USA")
        decay          = simulation.get("decay", 6)
        neutralization = simulation.get("neutralization", "SUBINDUSTRY").upper()

        passed     = 0
        weight_chk = "N/A"
        subsharpe  = -1
        for chk in payload.get("is", {}).get("checks", []):
            passed += chk.get("result") == "PASS"
            if chk.get("name") == "CONCENTRATED_WEIGHT":
                weight_chk = chk.get("result", "N/A")
            if chk.get("name") == "LOW_SUB_UNIVERSE_SHARPE":
                subsharpe = chk.get("value", -1)

        return [
            passed, delay, region, neutralization, decay, truncation,
            payload.get("is", {}).get("sharpe", 0),
            payload.get("is", {}).get("fitness", 0),
            round(100 * payload.get("is", {}).get("turnover", 0), 2),
            weight_chk, subsharpe, -1,
            universe,
            f"https://platform.worldquantbrain.com/alpha/{alpha_id}",
            alpha,
        ]

    def _retry_state(self, uid, code, stage, attempt, delay, http=None):
        deadline = datetime.datetime.now() + datetime.timedelta(seconds=delay)
        self._set_item_state(uid, code, state=f"{stage}_retry", stage=stage,
                             attempt_count=attempt, http_status=http, retryable=True,
                             error_code=f"http_{http}" if http else "connection_error",
                             next_retry_at=deadline.isoformat())

    @contextmanager
    def _submit_window(self, gate):
        # Keep long quota sleeps outside the cross-process reservation.
        while not self._stop_flag.check():
            with lease(Path(CLI_STATE_DIR, "submit.lock"), timeout=0) as acquired:
                delay = 0.25
                if acquired:
                    delay = float(gate.read_text()) - time.time() if gate.exists() else 0
                    if delay <= 0:
                        yield True
                        return
            if not _sleep_with_stop(self._stop_flag, delay):
                break
        yield False

    def _submit(self, uid, code, settings, previous_attempts):
        gate = Path(CLI_STATE_DIR, "submit.after")
        for attempt in range(previous_attempts + 1, 4):
            if not self._wait_for_simulation_quota():
                break
            with self._submit_lock, self._submit_window(gate) as acquired:
                if not acquired or not self._wait_for_submit_pace_locked():
                    break
                if self._stop_flag.check():
                    break
                with atomic_text(gate) as fh:
                    fh.write(str(time.time() + SIMULATION_SUBMIT_INTERVAL_SECONDS))
                self._set_item_state(uid, code, state="submitting", stage="submit", attempt_count=attempt,
                                     retryable=False, next_retry_at=None)
                wait, http = 0, None
                try:
                    r = self.post(f"{BRAIN_API_BASE}/simulations", json={
                        "regular": code, "type": "REGULAR", "settings": settings,
                    }, timeout=30, allow_redirects=False)
                    http = r.status_code
                    if 200 <= http < 300 and r.headers.get("Location"):
                        try:
                            url = checked_simulation_url(urljoin(r.url, r.headers["Location"]))
                        except (ValueError, requests.RequestException):
                            return None, dict(state="submit_unknown", error="Blocked unsafe simulation Location",
                                              error_code="submit_unknown", retryable=False)
                        self._record_poll_state(uid, code, simulation_url=url, http_status=http,
                                                state="submitted")
                        self._record_simulation_quota(r)
                        return url, None
                    self._record_simulation_quota(r)
                    if http == 429:
                        fallback = self._quota_wait_seconds() or SIMULATION_429_FALLBACK_WAIT_SECONDS
                        wait = _retry_after_seconds(r.headers, fallback)
                    elif http == 401:
                        wait = 0
                    elif 400 <= http < 500 and http != 408:
                        return None, dict(state="failed", error=f"Submit HTTP {http}",
                                          error_code="rejected", http_status=http, retryable=False)
                    else:
                        return None, dict(state="submit_unknown", error=f"Unconfirmed submit HTTP {http}",
                                          error_code="submit_unknown", http_status=http, retryable=False)
                except requests.ConnectTimeout:
                    wait = 2 ** attempt
                except requests.RequestException as exc:
                    return None, dict(state="submit_unknown", error=str(exc), error_code="submit_unknown",
                                      retryable=False)
                finally:
                    self._last_simulation_submit_at = time.monotonic()
                    cooldown = max(SIMULATION_SUBMIT_INTERVAL_SECONDS, wait, self._quota_wait_seconds())
                    with atomic_text(gate) as fh:
                        fh.write(str(time.time() + cooldown))
                self._retry_state(uid, code, "submit", attempt, wait, http)
            if attempt == 3:
                break
            if http == 401:
                if not self._wait_for_session_refresh("Saved session expired while submitting a simulation.",
                                                      r, cooldown_key="cli-sim-submit-auth-refresh"):
                    break
            elif not _sleep_with_stop(self._stop_flag, wait):
                break
        if self._stop_flag.check():
            return None, dict(state="stopped", error="Stopped by user")
        return None, dict(state="failed", error="Submit retry budget exhausted",
                          error_code="retry_exhausted", retryable=False, next_retry_at=None)

    def _details_get(self, uid, code, alpha_id, reconcile):
        url = alpha_url(alpha_id)
        if reconcile:
            return self._get_result(url)
        saved = self._simulation_item_state(uid)
        start = saved.get("attempt_count", 0) if saved.get("state") == "details_retry" else 0
        for attempt in range(start + 1, 4):
            if self._stop_flag.check():
                return None
            try:
                response = self._get_result(url)
                if response.status_code not in SIMULATION_TRANSIENT_POLL_STATUSES | {429} or attempt == 3:
                    return response
                wait = _retry_after_seconds(response.headers, 2 ** attempt)
                http = response.status_code
            except (requests.Timeout, requests.ConnectionError):
                if attempt == 3:
                    raise
                wait, http = 2 ** attempt, None
            self._retry_state(uid, code, "details", attempt, wait, http)
            if not _sleep_with_stop(self._stop_flag, wait):
                return None
        raise RuntimeError("Details retry budget exhausted")

    def _fetch_alpha_row(
        self,
        alpha_id: str,
        simulation: dict,
        *,
        row_uuid: str,
        simulation_url: Optional[str] = None,
        reconcile: bool = False,
    ) -> Optional[dict]:
        alpha = simulation.get("code", "").strip()
        try:
            r = self._details_get(row_uuid, alpha, alpha_id, reconcile)
            if r is None:
                return None
            if not reconcile and r.status_code == 401:
                if not self._wait_for_session_refresh(
                    "Saved session expired while fetching alpha details.",
                    r,
                    cooldown_key="cli-sim-alpha-auth-refresh",
                ) or self._stop_flag.check():
                    return None
                r = self._get_result(alpha_url(alpha_id))
                if r.status_code == 401:
                    raise requests.exceptions.HTTPError("Unauthorized after WQ session refresh.", response=r)
            r.raise_for_status()
            payload = r.json()
            _check_details(payload, alpha_id, simulation)
            alpha_details_file = _write_alpha_details_payload(alpha_id, payload)
        except AmbiguousSimulation:
            raise
        except Exception as exc:
            if reconcile:
                raise
            http = getattr(getattr(exc, "response", None), "status_code", None)
            transient = http in SIMULATION_TRANSIENT_POLL_STATUSES | {429} or isinstance(
                exc, (requests.Timeout, requests.ConnectionError))
            return {
                "uuid": row_uuid, "stage": "details", "retryable": False, "next_retry_at": None,
                "error_code": "retry_exhausted" if transient else "details_error",
                "http_status": http,
                "simulation": simulation,
                "alpha": alpha,
                "alpha_id": alpha_id,
                "simulation_url": simulation_url,
                "status": "failed",
                "error": f"Failed to fetch alpha details: {exc}",
            }

        row = self._alpha_row_from_payload(alpha_id, simulation, payload)
        return {
            "uuid": row_uuid,
            "row": row,
            "simulation": simulation,
            "status": "done",
            "alpha_id": alpha_id,
            "simulation_url": simulation_url,
            "alpha_details_file": alpha_details_file,
        }

    def simulate(self, params: List[dict]) -> List[dict]:
        if self.login_expired:
            return []
        job = JobStore.get(self._job_id) if self._job_id else {}
        completed = []
        done = {r["uuid"] for r in job.get("completed_rows", [])}
        failed = {r["uuid"] for r in job.get("failed_items", [])}
        finished = done | failed
        registry = get_registry()
        if not done:
            _sync_results(self._csv_file, [])
        if self._job_id:
            # A killed executor can leave a committed result without a manifest row.
            committed = registry.completed_simulations(self._job_id)
            finished.update(committed)  # Never resubmit if repairing the local files fails.
            if done:
                issues = {"ambiguous": [], "errors": []}
                completed = _repair_completed(job, self._csv_file, registry, committed, issues, recovered=False)
                for issue in issues["ambiguous"] + issues["errors"]:
                    self._emit(f"Could not verify completed simulation: {issue}")
            for sim in params:
                uid = sim["uuid"]
                if uid in committed and uid not in done:
                    saved = self._simulation_item_state(uid)
                    try:
                        result = _committed_result(committed[uid], sim, uid, saved.get("alpha_id"),
                                                   saved.get("simulation_url"))
                        _save_success(self._job_id, self._csv_file, result, registry, completed, committed=True)
                    except Exception as exc:
                        self._emit(f"Could not restore completed simulation {uid}: {exc}")
        with ThreadPoolExecutor(max_workers=SIMULATION_MAX_WORKERS) as executor:
            futures = {executor.submit(self._process_one, sim): sim for sim in params
                       if sim.get("uuid") not in finished}
            for future in as_completed(futures):
                sim = futures[future]
                if future.cancelled():
                    continue
                if self._stop_flag.check():
                    for pending in futures:
                        pending.cancel()
                try:
                    result = future.result()
                    if result is None and (self._stop_flag.check() or self.login_expired):
                        continue
                    if not result:
                        raise RuntimeError("Missing simulation result")
                    if result.get("state") == "stopped":
                        continue
                except AmbiguousSimulation as exc:
                    result = dict(state="ambiguous", error_code="ambiguous", error=str(exc))
                except Exception as exc:
                    result = {"error": str(exc), "error_code": "internal_error"}
                if result.get("status") != "done":
                    self._save_failure(sim, result, registry)
                    continue
                try:
                    if self._job_id:
                        _save_success(self._job_id, self._csv_file, result, registry, completed)
                    else:
                        registry.record_simulation_row(result["row"], job_id=None, params=sim)
                        _sync_results(self._csv_file, completed + [result])
                        completed.append(result)
                except Exception as exc:
                    self._emit(f"Could not save completed simulation {result.get('uuid')}: {exc}")
                    continue
        return completed

    def _save_failure(self, sim, result, registry):
        uid = sim.get("uuid") or result.get("uuid")
        state = self._simulation_item_state(uid)
        failure = dict(state, **result)
        failure.update(uuid=uid, alpha=sim["code"].strip(), status="failed")
        if failure.get("state") == "submitting":
            failure.update(state="submit_unknown", error_code="submit_unknown")
        elif failure.get("state") not in ("submit_unknown", "ambiguous"):
            failure["state"] = "failed"
        failure.update(retryable=False, next_retry_at=None)
        try:
            if failure.get("error_code") not in ("internal_error", "ambiguous"):
                registry.record_simulation(sim["code"], job_id=self._job_id, status="failed",
                                           params=sim, error=failure.get("error"))
        except Exception as exc:
            failure.update(registry_error=str(exc), error_code="internal_error")
        if self._job_id:
            def save(job):
                job.setdefault("failed_items", []).append(failure)
                for item in job["simulation_items"]:
                    if item["uuid"] == uid:
                        item.update(failure)
                _refresh_simulation_summary(job)
                job["progress_message"] = f"Processed {job['processed_count']}/{job['total_count']}"
            JobStore.mutate(self._job_id, save)
        self._emit(f"Error: {failure.get('error')}")

    def _process_one(self, simulation: dict) -> Optional[dict]:
        """Limit concurrent simulation lifecycles across local executors."""
        while not self._stop_flag.check():
            for slot in range(SIMULATION_MAX_WORKERS):
                with lease(Path(CLI_STATE_DIR, f"simulation.slot.{slot}"), timeout=0) as acquired:
                    if acquired:
                        return self._run_item(simulation)
            time.sleep(0.25)
        return None

    def _run_item(self, simulation):
        """Submit only pending items, otherwise resume the known remote operation."""
        if self.login_expired or self._stop_flag.check():
            return None

        alpha        = simulation.get("code", "").strip()
        row_uuid = simulation.get("uuid") or _uuid_mod.uuid4().hex
        saved = {}
        if self._job_id:
            job = JobStore.get(self._job_id)
            saved = next((i for i in job["simulation_items"] if i.get("uuid") == row_uuid), {})
            _check_reference(job, row_uuid, saved)
            if not _simulation_params_by_uuid_or_alpha(job, saved):
                raise AmbiguousSimulation("Item does not match saved simulation parameters")
        if saved.get("next_retry_at"):
            delay = (datetime.datetime.fromisoformat(saved["next_retry_at"]) - datetime.datetime.now()).total_seconds()
            if not _sleep_with_stop(self._stop_flag, delay):
                return None
        nxt = saved.get("simulation_url")
        if nxt:
            nxt = checked_simulation_url(nxt)
        if saved.get("alpha_id"):
            return self._fetch_alpha_row(saved["alpha_id"], simulation, row_uuid=row_uuid, simulation_url=nxt)
        if self._job_id and not nxt and saved.get("state") not in ("pending", "submit_retry"):
            return dict(uuid=row_uuid, error="Prior submission outcome unknown", state="submit_unknown",
                        error_code="submit_unknown", retryable=False)
        active_elapsed_seconds = saved.get("active_runtime_seconds", 0.0)
        active_started_at_monotonic: Optional[float] = None

        def _start_active_timer():
            nonlocal active_started_at_monotonic
            if active_started_at_monotonic is None:
                active_started_at_monotonic = time.monotonic()

        def _active_elapsed() -> float:
            if active_started_at_monotonic is None:
                return active_elapsed_seconds
            return active_elapsed_seconds + (time.monotonic() - active_started_at_monotonic)

        def _pause_active_timer() -> float:
            nonlocal active_elapsed_seconds, active_started_at_monotonic
            if active_started_at_monotonic is not None:
                active_elapsed_seconds += time.monotonic() - active_started_at_monotonic
                active_started_at_monotonic = None
            return active_elapsed_seconds

        def _active_fields(timer_state: str) -> dict:
            return {
                "active_runtime_seconds": _active_elapsed(),
                "active_timeout_seconds": SIMULATION_ACTIVE_TIMEOUT_SECONDS,
                "active_timer_state": timer_state,
            }

        def _job_auth_waiting() -> bool:
            if not self._job_id:
                return False
            job = JobStore.get(self._job_id) or {}
            return bool(job.get("auth_waiting"))

        def _timeout_result() -> dict:
            elapsed = _pause_active_timer()
            message = (
                "Simulation active runtime exceeded "
                f"{_format_seconds(SIMULATION_ACTIVE_TIMEOUT_SECONDS)} "
                f"(active={_format_seconds(elapsed)})."
            )
            self._record_poll_state(
                row_uuid,
                alpha,
                simulation_url=nxt,
                state="failed",
                error=message,
                **_active_fields("timed_out"),
            )
            return self._result_with_state(row_uuid, {"uuid": row_uuid, "error": message, "alpha": alpha})

        def _check_active_timeout() -> Optional[dict]:
            if _active_elapsed() >= SIMULATION_ACTIVE_TIMEOUT_SECONDS:
                return _timeout_result()
            return None

        def _sleep_while_active(seconds: float) -> str:
            remaining = SIMULATION_ACTIVE_TIMEOUT_SECONDS - _active_elapsed()
            if self._stop_flag.check():
                return "stopped"
            if remaining <= 0:
                return "timeout"
            requested = max(float(seconds), 0.0)
            if requested <= 0:
                return "ok"
            active_sleep_seconds = min(requested, remaining)
            target_elapsed = _active_elapsed() + active_sleep_seconds
            paused_for_auth = False
            while _active_elapsed() < target_elapsed:
                if self._stop_flag.check():
                    return "stopped"
                if _job_auth_waiting():
                    _pause_active_timer()
                    if not paused_for_auth:
                        self._record_poll_state(
                            row_uuid,
                            alpha,
                            simulation_url=nxt,
                            state="auth_waiting",
                            **_active_fields("paused"),
                        )
                        paused_for_auth = True
                    time.sleep(1.0)
                    continue
                if paused_for_auth:
                    _start_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        state="polling",
                        **_active_fields("active"),
                    )
                    paused_for_auth = False
                time.sleep(min(1.0, max(target_elapsed - _active_elapsed(), 0.0)))
            if self._stop_flag.check():
                return "stopped"
            if _active_elapsed() >= SIMULATION_ACTIVE_TIMEOUT_SECONDS:
                return "timeout"
            return "ok"

        if not nxt:
            nxt, failure = self._submit(row_uuid, alpha, saved.get("effective_settings") or
                                        _effective_settings(simulation), saved.get("attempt_count", 0))
            if failure:
                return dict(failure, uuid=row_uuid, alpha=alpha)
        _start_active_timer()

        # Poll for completion
        alpha_link = None
        transient_poll_errors = saved.get("attempt_count", 0) if saved.get("state") == "poll_retry" else 0
        while True:
            if self._stop_flag.check():
                _pause_active_timer()
                self._record_poll_state(
                    row_uuid,
                    alpha,
                    simulation_url=nxt,
                    state="stopped",
                    **_active_fields("stopped"),
                )
                return None
            timeout_result = _check_active_timeout()
            if timeout_result:
                return timeout_result
            try:
                r = self._get_result(checked_simulation_url(nxt))
                if r.status_code in SIMULATION_TRANSIENT_POLL_STATUSES:
                    transient_poll_errors += 1
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        http_status=r.status_code,
                        state="polling",
                        **_active_fields("active"),
                    )
                    default_wait = min(2 ** min(transient_poll_errors, 6), SIMULATION_POLL_BACKOFF_MAX_SECONDS)
                    wait_seconds = _retry_after_seconds(r.headers, default_wait)
                    self._emit(
                        f"WQ simulation polling returned {r.status_code}; "
                        f"retrying same simulation URL in {wait_seconds}s — {alpha[:30]}"
                    )
                    self._retry_state(row_uuid, alpha, "poll", transient_poll_errors, wait_seconds, r.status_code)
                    sleep_state = _sleep_while_active(wait_seconds)
                    if sleep_state == "stopped":
                        return None
                    if sleep_state == "timeout":
                        return _timeout_result()
                    continue
                if r.status_code == 401:
                    _pause_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        http_status=r.status_code,
                        state="auth_waiting",
                        **_active_fields("paused"),
                    )
                    if not self._wait_for_session_refresh(
                        "Saved session expired while polling simulation status.",
                        r,
                        cooldown_key="cli-sim-poll-auth-refresh",
                    ):
                        return None
                    _start_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        state="polling",
                        **_active_fields("active"),
                    )
                    continue
                r.raise_for_status()
                rj   = r.json()
                transient_poll_errors = 0
                status = str(rj.get("status", "")).upper()
                progress = rj.get("progress", 0)
                if rj.get("alpha") and status not in SIMULATION_ERROR_STATUSES:
                    alpha_link = rj["alpha"]
                    _pause_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        http_status=r.status_code,
                        simulation_status=status,
                        progress=progress,
                        alpha_id=alpha_link,
                        state="completed",
                        **_active_fields("stopped"),
                    )
                    break
                self._record_poll_state(
                    row_uuid,
                    alpha,
                    simulation_url=nxt,
                    http_status=r.status_code,
                    simulation_status=status,
                    progress=progress,
                    state="polling",
                    **_active_fields("active"),
                )
                if status in SIMULATION_ERROR_STATUSES:
                    message = rj.get("message") or f"Simulation ended with status {status}."
                    _pause_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        state="failed",
                        error=message,
                        **_active_fields("stopped"),
                    )
                    return self._result_with_state(row_uuid, {"uuid": row_uuid, "error": message, "alpha": alpha})
                if status in SIMULATION_DONE_STATUSES:
                    message = f"Simulation ended with status {status} but no alpha id was returned."
                    _pause_active_timer()
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        state="failed",
                        error=message,
                        **_active_fields("stopped"),
                    )
                    return self._result_with_state(row_uuid, {"uuid": row_uuid, "error": message, "alpha": alpha})
                self._emit(f"  Progress {int(100 * progress)}% — {alpha[:30]}")
                wait_seconds = _retry_after_seconds(r.headers)
            except requests.exceptions.HTTPError as exc:
                if exc.response.status_code == 429:
                    transient_poll_errors += 1
                    wait_seconds = _retry_after_seconds(exc.response.headers, 15)
                    self._record_poll_state(
                        row_uuid,
                        alpha,
                        simulation_url=nxt,
                        http_status=exc.response.status_code,
                        state="polling",
                        **_active_fields("active"),
                    )
                    self._retry_state(row_uuid, alpha, "poll", transient_poll_errors, wait_seconds, r.status_code)
                    sleep_state = _sleep_while_active(wait_seconds)
                    if sleep_state == "stopped":
                        return None
                    if sleep_state == "timeout":
                        return _timeout_result()
                    continue
                _pause_active_timer()
                self._record_poll_state(
                    row_uuid,
                    alpha,
                    simulation_url=nxt,
                    state="failed",
                    error=str(exc),
                    **_active_fields("stopped"),
                )
                return self._result_with_state(row_uuid, {"uuid": row_uuid, "error": str(exc), "alpha": alpha})
            except (requests.Timeout, requests.ConnectionError):
                transient_poll_errors += 1
                wait_seconds = min(2 ** min(transient_poll_errors, 6), SIMULATION_POLL_BACKOFF_MAX_SECONDS)
                self._retry_state(row_uuid, alpha, "poll", transient_poll_errors, wait_seconds)
            except AmbiguousSimulation:
                raise
            except Exception as exc:
                _pause_active_timer()
                self._record_poll_state(
                    row_uuid,
                    alpha,
                    simulation_url=nxt,
                    state="failed",
                    error=str(exc),
                    **_active_fields("stopped"),
                )
                return self._result_with_state(row_uuid, {"uuid": row_uuid, "error": str(exc), "alpha": alpha})

            sleep_state = _sleep_while_active(wait_seconds)
            if sleep_state == "stopped":
                return None
            if sleep_state == "timeout":
                return _timeout_result()

        # Fetch alpha details
        result = self._fetch_alpha_row(alpha_link, simulation, row_uuid=row_uuid, simulation_url=nxt)
        return self._result_with_state(row_uuid, result) if result is not None else None


# ---------------------------------------------------------------------------
# Simulate service
# ---------------------------------------------------------------------------

def _balanced_delimiters(text: str) -> dict:
    """Return delimiter-balance diagnostics for a FASTEXPR-like string."""
    stack = []
    pairs = {")": "(", "]": "["}
    quote_count = 0
    for char in text:
        if char == '"':
            quote_count += 1
        elif char in "([":
            stack.append(char)
        elif char in ")]":
            if not stack or stack[-1] != pairs[char]:
                return {
                    "ok": False,
                    "reason": f"unmatched closing delimiter {char!r}",
                }
            stack.pop()
    if stack:
        return {"ok": False, "reason": f"unclosed delimiter {stack[-1]!r}"}
    if quote_count % 2:
        return {"ok": False, "reason": "unbalanced double quotes"}
    return {"ok": True}


def _normalise_validation_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _distribution(values: list[Any]) -> dict:
    counts: dict[str, int] = {}
    for value in values:
        key = _normalise_validation_value(value)
        counts[key] = counts.get(key, 0) + 1
    return dict(sorted(counts.items(), key=lambda item: item[0]))


def _formula_warnings(params, warnings):
    estimates, scopes = [], {}
    for index, item in enumerate(params):
        if not isinstance(item, dict):
            continue
        code = re.sub(r'"[^"]*"|//[^\n]*|/\*.*?\*/', ' ', str(item.get("code", "")), flags=re.S)
        count = len(re.findall(r"\b[A-Za-z_]\w*\s*\(|==|!=|>=|<=|&&|\|\||[-+*/^<>?]", code))
        estimates.append(dict(index=index, estimated_operators=count))
        if count > 64:
            warnings.append(dict(index=index, message="Estimated operator count exceeds 64", count=count))
        scope = tuple(str(item.get(k, default)) for k, default in
                      (("region", "USA"), ("delay", 1), ("universe", "TOP3000")))
        fields = scopes.setdefault(scope, {})
        for name in set(re.findall(r"\b[A-Za-z_]\w*\b(?!\s*\()", code)):
            fields.setdefault(name, []).append(index)
    path = Path(_datasets_db_path(DATASETS_DIR))
    if path.is_file():
        try:
            with sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True) as conn:
                for scope, fields in scopes.items():
                    for name, coverage, alphas in conn.execute(
                        """SELECT field_id, coverage, alpha_count FROM dataset_fields
                           WHERE region=? AND delay=? AND universe=? AND coverage < 0.5""", scope):
                        for index in fields.get(name, []):
                            warnings.append(dict(index=index, message="Field coverage below 50%",
                                                 field=name, coverage=coverage, alpha_count=alphas))
        except sqlite3.Error:
            warnings.append(dict(message="Coverage cache unavailable"))
    return estimates


class InvalidSimulationParams(ValueError):
    def __init__(self, report):
        self.report = report
        super().__init__(report["errors"][0]["message"])


def _simulation_input_errors(params):
    """Check executable fields without consulting the live catalog or local cache."""
    if not isinstance(params, list) or not params:
        return [{"message": "params payload must be a nonempty list"}]
    errors = []
    for index, item in enumerate(params):
        if not isinstance(item, dict):
            errors.append(dict(index=index, message="parameter entry must be a dict"))
            continue
        for key in ("code", "neutralization", "universe", "region", "nanHandling", "pasteurization"):
            if key == "code" or key in item:
                value = item.get(key)
                if not isinstance(value, str) or not value.strip():
                    errors.append(dict(index=index, field=key, message=f"{key} must be a nonempty string"))
        for key in ("delay", "decay"):
            if key in item and type(item[key]) is not int:
                errors.append(dict(index=index, field=key, message=f"{key} must be an integer"))
        if "truncation" in item:
            value = item["truncation"]
            if type(value) is not int and (type(value) is not float or not math.isfinite(value)):
                errors.append(dict(index=index, field="truncation", message="truncation must be a finite number"))
    return errors


def validate_simulation_params_payload(params: Any, meta: Any = None) -> dict:
    """Validate simulation params and optional experiment metadata.

    This function is intentionally local and schema-light: it catches malformed
    batches before enqueue without calling WQ Brain or depending on live API
    choices.
    """
    errors = _simulation_input_errors(params)
    warnings: list[dict] = []

    if not isinstance(params, list):
        return {
            "status": "invalid",
            "valid": False,
            "params_count": 0,
            "meta_count": None,
            "errors": errors,
            "warnings": [],
        }

    code_counts: dict[str, int] = {}
    settings_values: dict[str, list[Any]] = {
        key: [] for key in ["region", "delay", "universe", "neutralization", "decay", "truncation"]
    }
    full_key_counts: dict[tuple[str, ...], int] = {}

    for idx, item in enumerate(params):
        if not isinstance(item, dict):
            continue

        code = item.get("code")
        if isinstance(code, str) and code.strip():
            code = code.strip()
            code_counts[code] = code_counts.get(code, 0) + 1
            balanced = _balanced_delimiters(code)
            if not balanced.get("ok"):
                errors.append({
                    "index": idx,
                    "message": f"code delimiter check failed: {balanced.get('reason')}",
                })

        for key in settings_values:
            if key in item:
                settings_values[key].append(item.get(key))

        full_key = tuple(
            _normalise_validation_value(item.get(key))
            for key in SIMULATION_META_ALIGNMENT_KEYS
        )
        full_key_counts[full_key] = full_key_counts.get(full_key, 0) + 1

    duplicate_codes = [
        {"code": code, "count": count}
        for code, count in sorted(code_counts.items(), key=lambda item: (-item[1], item[0]))
        if count > 1
    ]
    duplicate_param_keys = [
        {"key": list(key), "count": count}
        for key, count in sorted(full_key_counts.items(), key=lambda item: (-item[1], item[0]))
        if count > 1
    ]

    if duplicate_codes:
        warnings.append({
            "message": "duplicate code values found",
            "count": len(duplicate_codes),
        })
    if duplicate_param_keys:
        warnings.append({
            "message": "duplicate code/settings parameter keys found",
            "count": len(duplicate_param_keys),
        })

    meta_count = None
    if meta is not None:
        if not isinstance(meta, list):
            errors.append({"message": "meta payload must be a list"})
        else:
            meta_count = len(meta)
            if len(meta) != len(params):
                errors.append({
                    "message": "meta length does not match params length",
                    "params_count": len(params),
                    "meta_count": len(meta),
                })
            for idx, meta_item in enumerate(meta):
                if not isinstance(meta_item, dict):
                    errors.append({"index": idx, "message": "meta entry must be a dict"})
                    continue
                if idx >= len(params) or not isinstance(params[idx], dict):
                    continue
                param_item = params[idx]
                for key in SIMULATION_META_ALIGNMENT_KEYS:
                    if key not in meta_item or key not in param_item:
                        continue
                    left = _normalise_validation_value(param_item.get(key))
                    right = _normalise_validation_value(meta_item.get(key))
                    if left != right:
                        errors.append({
                            "index": idx,
                            "field": key,
                            "message": "meta value does not match params value",
                            "params_value": param_item.get(key),
                            "meta_value": meta_item.get(key),
                        })

    settings_distribution = {
        key: _distribution(values)
        for key, values in settings_values.items()
        if values
    }

    valid = not errors
    return {
        "status": "ok" if valid else "invalid",
        "valid": valid,
        "params_count": len(params),
        "meta_count": meta_count,
        "operator_estimates": _formula_warnings(params, warnings),
        "operator_limit": 64,
        "unique_code_count": len(code_counts),
        "duplicate_code_count": len(duplicate_codes),
        "duplicate_param_key_count": len(duplicate_param_keys),
        "duplicate_codes": duplicate_codes[:20],
        "duplicate_param_keys": duplicate_param_keys[:20],
        "settings_distribution": settings_distribution,
        "errors": errors,
        "warnings": warnings,
    }


def simulation_experiment_manifest(
    *,
    concept: Optional[str] = None,
    branch: Optional[str] = None,
    params_file: Optional[str] = None,
    meta_file: Optional[str] = None,
) -> Optional[dict]:
    manifest = {
        "concept": concept,
        "branch": branch,
        "params_file": os.path.abspath(params_file) if params_file else None,
        "meta_file": os.path.abspath(meta_file) if meta_file else None,
    }
    compact = {key: value for key, value in manifest.items() if value}
    return compact or None


def simulation_job_summary(job: dict) -> dict:
    """Return a small job summary suitable for list/status overviews."""
    summary = job.get("summary") or {}
    experiment = job.get("experiment") or {}
    payload = job["params"] if isinstance(job.get("params"), dict) else {}
    params = payload.get("params") or []
    return {
        "id": job.get("id"),
        "type": job.get("type"),
        "status": job.get("status"),
        "created_at": job.get("created_at"),
        "updated_at": job.get("updated_at"),
        "total_count": summary.get("total_count", job.get("total_count", len(params))),
        "processed_count": summary.get("processed_count", job.get("processed_count")),
        "completed_count": summary.get("completed_count", job.get("completed_count")),
        "failed_count": summary.get("failed_count", job.get("failed_count")),
        "recovered_count": summary.get("recovered_count", job.get("recovered_count")),
        "progress_message": job.get("progress_message"),
        "result_file": job.get("result_file"),
        "error": job.get("error"),
        "executor": _simulation_job_executor(job),
        "executor_alive": job.get("status") == "running" and _is_process_running(job.get("pid")),
        "heartbeat_at": job.get("heartbeat_at"),
        "auth_waiting": bool(job.get("auth_waiting")),
        "fully_successful": job.get("fully_successful"),
        "resume_count": job.get("resume_count", 0),
        "owner_job_id": job.get("owner_job_id") or payload.get("owner_job_id"),
        "concept": experiment.get("concept"),
        "branch": experiment.get("branch"),
        "params_file": experiment.get("params_file"),
        "meta_file": experiment.get("meta_file"),
    }


def _effective_settings(sim):
    defaults = dict(nanHandling="OFF", delay=1, universe="TOP3000", truncation=0.1,
                    pasteurization="ON", region="USA", decay=6, neutralization="SUBINDUSTRY")
    settings = {k: sim.get(k, v) for k, v in defaults.items()}
    settings["neutralization"] = settings["neutralization"].upper()
    return dict(settings, instrumentType="EQUITY", unitHandling="VERIFY", language="FASTEXPR",
                visualization=False)


def _prepare_items(params, meta=None):
    seen = set()
    items = []
    for index, sim in enumerate(params):
        uid = str(sim.get("uuid") or _uuid_mod.uuid4().hex)
        if uid in seen:
            uid = _uuid_mod.uuid4().hex
        seen.add(uid)
        sim["uuid"] = uid
        metadata = meta[index] if meta is not None else sim.get("meta", {})
        label = sim.get("label")
        if label is None and isinstance(metadata, dict):
            label = metadata.get("label")
        items.append(dict(uuid=uid, alpha=sim["code"].strip(), state="pending", label=label, meta=metadata,
                          input_index=index, effective_settings=_effective_settings(sim)))
    return items


def simulate_enqueue(
    params: List[dict],
    credentials_path: str = CREDS_PATH,
    executor: str = "worker",
    owner_job_id: Optional[str] = None,
    experiment: Optional[dict] = None,
    meta: Optional[list] = None,
    request_id: Optional[str] = None,
) -> str:
    """Reserve the request before registering it. Only publish fully queued jobs."""
    validation = validate_simulation_params_payload(params, meta)
    if not validation["valid"]:
        raise InvalidSimulationParams(validation)
    if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
        raise ValueError("Expected a nonempty request_id")
    # Preserve intentional reruns without a key. Explicit item IDs can also identify a retry.
    key = ["request", request_id] if request_id else None
    if key is None and params and all(p.get("uuid") for p in params):
        key = ["items", [str(p["uuid"]) for p in params]]
    fingerprint = hashlib.sha256(json.dumps(
        [params, credentials_path, executor, owner_job_id, experiment, meta],
        sort_keys=True, default=str).encode()).hexdigest()
    job_id = (_uuid_mod.uuid5(_uuid_mod.NAMESPACE_URL, "brain/enqueue/" + json.dumps(key)).hex
              if key else _uuid_mod.uuid4().hex[:12])
    params = [dict(p) for p in params]
    items = _prepare_items(params, meta)
    job_payload = {
        "params":           params,
        "credentials_path": credentials_path,
        "executor":         executor or "worker",
    }
    if owner_job_id:
        job_payload["owner_job_id"] = owner_job_id
    extra = dict(status="preparing", request_id=request_id, request_fingerprint=fingerprint,
                 simulation_items=items, resume_version=1, total_count=len(params),
                 completed_rows=[], recovered_items=[], failed_items=[])
    if experiment:
        extra["experiment"] = experiment
    with lease(Path(JOBS_DIR, f".{job_id}.enqueue")):
        job = JobStore.get(job_id)
        if job is None:
            JobStore.create("simulate", job_payload, extra=extra, job_id=job_id)
        else:
            if not key or job.get("request_fingerprint") != fingerprint:
                raise ValueError("Request ID already used for different input")
            if job["status"] != "preparing":
                return job_id
            params = job["params"]["params"]
        get_registry().record_queued_many(params, job_id=job_id)

        def publish(current):
            if current["status"] == "preparing":
                current["status"] = "stopped" if JobStore.is_stop_requested(job_id) else "pending"
        JobStore.mutate(job_id, publish)
    return job_id


def _choice_values(choices) -> List[Any]:
    if not isinstance(choices, list):
        return []
    return [item.get("value") for item in choices if isinstance(item, dict) and "value" in item]


def _choice_map_by_region(setting_schema: dict) -> Dict[str, List[Any]]:
    choices = setting_schema.get("choices")
    try:
        region_map = choices["instrumentType"]["EQUITY"]["region"]
    except (TypeError, KeyError):
        return {}
    if not isinstance(region_map, dict):
        return {}
    return {
        str(region): _choice_values(values)
        for region, values in region_map.items()
    }


def _setting_summary(setting_schema: dict) -> dict:
    summary = {
        "type": setting_schema.get("type"),
        "required": bool(setting_schema.get("required")),
    }
    if "minValue" in setting_schema:
        summary["min"] = setting_schema.get("minValue")
    if "maxValue" in setting_schema:
        summary["max"] = setting_schema.get("maxValue")
    choices = setting_schema.get("choices")
    if isinstance(choices, list):
        summary["choices"] = _choice_values(choices)
    return summary


def _parse_simulation_options_schema(schema: dict, region: Optional[str] = None) -> dict:
    try:
        post_schema = schema["actions"]["POST"]
        settings = post_schema["settings"]["children"]
    except (TypeError, KeyError):
        return {
            "status": "error",
            "message": "Unexpected /simulations OPTIONS schema format.",
        }

    region_choices = []
    try:
        region_choices = _choice_values(settings["region"]["choices"]["instrumentType"]["EQUITY"])
    except (TypeError, KeyError):
        pass

    selected_region = region.upper() if region else None
    if selected_region and selected_region not in region_choices:
        return {
            "status": "error",
            "message": (
                f"Unknown region '{region}'. Available regions: "
                + ", ".join(str(item) for item in region_choices)
            ),
            "regions": region_choices,
        }

    result = {
        "status": "ok",
        "source": f"OPTIONS {BRAIN_API_BASE}/simulations",
        "type_choices": _choice_values(post_schema.get("type", {}).get("choices")),
        "regions": region_choices,
        "selected_region": selected_region,
        "settings": {},
    }

    for name, setting_schema in settings.items():
        if name in {"region", "universe", "delay", "neutralization"}:
            continue
        result["settings"][name] = _setting_summary(setting_schema)

    universe_by_region = _choice_map_by_region(settings.get("universe", {}))
    delay_by_region = _choice_map_by_region(settings.get("delay", {}))
    neutralization_by_region = _choice_map_by_region(settings.get("neutralization", {}))

    result["settings"]["region"] = _setting_summary(settings.get("region", {}))
    result["settings"]["region"]["choices"] = region_choices
    result["universe_by_region"] = universe_by_region
    result["delay_by_region"] = delay_by_region
    result["neutralization_by_region"] = neutralization_by_region

    if selected_region:
        result["region_options"] = {
            "region": selected_region,
            "universe": universe_by_region.get(selected_region, []),
            "delay": delay_by_region.get(selected_region, []),
            "neutralization": neutralization_by_region.get(selected_region, []),
        }

    return result


def simulation_options(
    credentials_path: str = CREDS_PATH,
    region: Optional[str] = None,
    raw: bool = False,
) -> dict:
    """Fetch official WQ Brain simulation OPTIONS schema and summarize it."""
    session = load_persisted_session(credentials_path)
    if session is None:
        return {
            "status": "error",
            "message": "No saved WQ session. Run auth login to start a Persona flow.",
        }

    try:
        response = session.options(f"{BRAIN_API_BASE}/simulations", timeout=20)
    except requests.exceptions.Timeout:
        return {"status": "error", "message": "Connection timed out."}
    except requests.exceptions.RequestException as exc:
        return {"status": "error", "message": f"Network error: {exc}"}

    if response.status_code == 401:
        return {
            "status": "error",
            "message": "Saved session is expired. Run auth login to start a Persona flow.",
        }
    if response.status_code != 200:
        return {
            "status": "error",
            "message": f"OPTIONS /simulations returned HTTP {response.status_code}.",
            "body": response.text[:1000],
        }

    try:
        schema = response.json()
    except ValueError:
        return {
            "status": "error",
            "message": "OPTIONS /simulations did not return JSON.",
            "body": response.text[:1000],
        }

    if raw:
        return {
            "status": "ok",
            "source": f"OPTIONS {BRAIN_API_BASE}/simulations",
            "schema": schema,
        }

    return _parse_simulation_options_schema(schema, region=region)


def _prepare_claim(job):
    """Validate before login so damaged or legacy state can never cause a fresh POST."""
    payload = job.get("params")
    params = payload.get("params") if isinstance(payload, dict) else None
    errors = _simulation_input_errors(params)
    if errors:
        raise ValueError(errors[0]["message"])
    if not job.get("resume_version"):
        if any(job.get(k) for k in ("simulation_items", "completed_rows", "failed_items", "recovered_items",
                                    "processed_count", "completed_count", "failed_count", "started_at", "result_file")):
            raise ValueError("Legacy job with progress requires reconcile")
        job.update(simulation_items=_prepare_items(params), resume_version=1)
    items = job.get("simulation_items")
    ids = {p.get("uuid") for p in params}
    if (job["resume_version"] != 1 or not isinstance(items, list) or len(items) != len(params)
            or not all(ids) or len(ids) != len(params) or {i.get("uuid") for i in items} != ids):
        raise ValueError("Inconsistent simulation item IDs")
    for key in ("failed_items", "completed_rows", "recovered_items"):
        records = job.get(key, [])
        if not isinstance(records, list) or any(r.get("uuid") not in ids for r in records):
            raise ValueError("Invalid simulation progress records")


def simulate_run(job_id: str, progress_cb=None) -> dict:
    with _execution_lease(job_id) as acquired:
        if not acquired:
            return {"status": "error", "message": "Simulation job is busy."}

        def claim(job):
            # Workers scan only pending jobs. An expired login requires an explicit run by ID.
            if job["type"] != "simulate" or job["status"] not in ("pending", "login_expired"):
                raise ValueError("Expected pending or login_expired simulation job")
            if JobStore.is_stop_requested(job_id):
                job.update(status="stopped", stop_reason="user")
            else:
                try:
                    _prepare_claim(job)
                except (AttributeError, KeyError, TypeError, ValueError) as exc:
                    job.update(status="needs_reconcile", error=str(exc), auth_waiting=False)
                    if isinstance(job.get("summary"), dict):
                        job["summary"]["status"] = job["status"]
                    return
                job.update(status="running", error=None, pid=os.getpid(), heartbeat_at=_now_iso(),
                           started_at=job.get("started_at") or _now_iso(), auth_waiting=False,
                           executor=_simulation_job_executor(job), progress_message="Simulation job claimed.",
                           owner_job_id=job["params"].get("owner_job_id"),
                           result_file=job.get("result_file") or os.path.join(DATA_DIR, f"job_{job_id}.csv"))
            _refresh_simulation_summary(job)

        try:
            job = JobStore.mutate(job_id, claim)
        except ValueError as exc:
            return {"status": "error", "message": str(exc)}
        if not job:
            return {"status": "error", "message": f"Job {job_id} not found."}
        if job["status"] != "running":
            return job

        stop = Event()
        def heartbeat():
            while not stop.wait(HEARTBEAT_SECONDS):
                try:
                    JobStore.update(job_id, heartbeat_at=_now_iso())
                except Exception:
                    logging.exception("Heartbeat failed for %s", job_id)

        thread = Thread(target=heartbeat, daemon=True)
        thread.start()
        try:
            return _run_claimed(job, progress_cb)
        finally:
            stop.set()
            thread.join()


def _run_claimed(job, progress_cb):
    job_id = job["id"]
    params = job["params"]["params"]
    credentials_path = job["params"].get("credentials_path", CREDS_PATH)
    output_csv = job["result_file"]
    # A synchronous auto-run cannot forward cancellation while blocked in login or polling.
    owner = job.get("owner_job_id") if _simulation_job_executor(job) == "parent" else None
    stop_flag = _StopFlag(job_id, owner)
    try:
        session = CLISimulationSession(
            credentials_path=credentials_path,
            job_id=job_id,
            output_csv=output_csv,
            progress_cb=progress_cb,
            stop_flag=stop_flag,
        )
        if not session.login_expired and not stop_flag.check():
            session.simulate(params)

        def _finish_job(done_job):
            stopped = stop_flag.check()
            _refresh_simulation_summary(done_job)
            incomplete = done_job["processed_count"] != done_job["total_count"] or any(
                f.get("error_code") in ("internal_error", "submit_unknown", "ambiguous")
                for f in done_job.get("failed_items", []))
            if stopped:
                done_job["status"] = "stopped"
            elif session.login_expired and done_job["processed_count"] < done_job["total_count"]:
                done_job["status"] = "login_expired"
                done_job["error"] = f"Refresh login, then retry with simulate run --job-id {job_id}."
            elif incomplete:
                done_job["status"] = "failed"
                done_job["error"] = "Incomplete results. Inspect failed_items before retrying."
            else:
                done_job["status"] = "done"
            done_job["result_file"] = output_csv
            done_job["auth_waiting"] = False
            done_job["summary"]["status"] = done_job["status"]
            done_job["progress_message"] = (
                "Stopped." if stopped else done_job["error"] if incomplete else
                f"Completed. completed={done_job['completed_count']} "
                f"failed={done_job['failed_count']} recovered={done_job['recovered_count']}"
            )
        JobStore.mutate(job_id, _finish_job)
    except Exception as exc:
        JobStore.update(job_id, status="failed", error=str(exc), progress_message=str(exc))

    final_job = JobStore.get(job_id)
    if final_job is not None and final_job["status"] != "login_expired":
        _notify_simulation_job_complete(final_job)
    return final_job


def simulate_status(job_id: str) -> Optional[dict]:
    return JobStore.get(job_id)


def _stop_job(job_id: str, kind: str) -> dict:
    def stop(job):
        if job.get("type") != kind:
            raise ValueError(f"Job {job_id} is not a {kind} job.")
        JobStore.request_stop(job_id)
        if job["status"] in ("pending", "preparing", "login_expired"):
            job.update(status="stopped", stop_reason="user", progress_message="Stopped before claim.")
            if kind == "simulate":
                _refresh_simulation_summary(job)

    try:
        job = JobStore.mutate(job_id, stop)
    except ValueError as exc:
        return {"status": "error", "message": str(exc)}
    if not job:
        return {"status": "error", "message": f"Job {job_id} not found."}
    return {"status": "ok", "message": f"Stop requested for {kind} job {job_id}."}


def simulate_stop(job_id: str) -> dict:
    return _stop_job(job_id, "simulate")


def simulate_results(job_id: str, limit: int = 100) -> Optional[dict]:
    """Return results from a completed simulation job."""
    job = JobStore.get(job_id)
    if job is None:
        return None
    # A legacy CSV can contain placeholders indistinguishable from real zeros.
    completed = job.get("completed_rows", [])
    snapshots = {i.get("uuid"): i for i in job.get("simulation_items", []) if i.get("uuid")}
    rows = []
    for entry in completed[:limit]:
        item = snapshots.get(entry.get("uuid"), {})
        row = dict(zip(SIM_CSV_HEADER, entry["row"]))
        row.update(uuid=entry.get("uuid"), alpha_id=entry.get("alpha_id"), result_status="done",
                   label=item.get("label"), meta=item.get("meta"), input_index=item.get("input_index"),
                   settings=item.get("effective_settings"))
        rows.append(row)
    return dict(job=job, rows=rows, total=len(completed))


def simulate_cleanup_stale(job_id: Optional[str] = None, *, resume=False) -> dict:
    """Only worker scans may requeue jobs with a durable pre-submit state."""
    jobs = [JobStore.get(job_id)] if job_id else JobStore.list_jobs("simulate")
    cleaned, skipped = [], []
    for job in jobs:
        if not job or job.get("status") != "running":
            continue
        target = job["id"]
        with _execution_lease(target) as acquired:
            current = JobStore.get(target)
            if not current or current["status"] != "running":
                continue
            if not acquired or (not current.get("resume_version") and _is_process_running(current.get("pid"))):
                skipped.append(dict(job_id=target, pid=current.get("pid"), reason="pid_running"))
                continue

            def cleanup(j):
                cancelled = JobStore.is_stop_requested(target)
                recover = resume and j.get("resume_version") == 1 and not cancelled and _simulation_job_executor(j) == "worker"
                j.update(status="pending" if recover else "stopped", auth_waiting=False,
                         stop_reason="user" if cancelled else "interrupted",
                         progress_message="Queued for recovery." if recover else "Stopped stale job.")
                if recover:
                    j["resume_count"] = j.get("resume_count", 0) + 1
                _refresh_simulation_summary(j)
            JobStore.mutate(target, cleanup)
            cleaned.append(dict(job_id=target, pid=current.get("pid")))

    return {
        "status": "ok",
        "checked_count": len([job for job in jobs if job]),
        "cleaned_count": len(cleaned),
        "cleaned": cleaned,
        "skipped": skipped,
    }


def _execution_lease(job_id):
    return lease(Path(JOBS_DIR, f".{job_id}.executor"), timeout=0)


def _same_item(left, right):
    # Secondary references can fill gaps in a legacy manifest, never override a UUID.
    if left.get("uuid") and right.get("uuid"):
        return left["uuid"] == right["uuid"]
    return any(left.get(k) and left[k] == right.get(k) for k in ("simulation_url", "alpha_id"))


def _sync_results(path, completed):
    """Replace verified links only. Keep unrelated legacy rows until recovered."""
    rows = [SIM_CSV_HEADER] + [item["row"] for item in completed]
    if os.path.isfile(path):
        with open(path, newline="", encoding="utf-8") as fh:
            previous = list(csv.reader(fh))
        if previous and previous[0] != SIM_CSV_HEADER:
            raise ValueError("Cannot merge unexpected simulation CSV header")
        verified = {alpha_id_from_link(row[13]) for row in rows[1:]} - {None}
        rendered = [[str(v) if v is not None else "" for v in row] for row in rows]
        for old in previous[1:]:
            if len(old) > 13 and alpha_id_from_link(old[13]) in verified:
                continue
            if old not in rendered:
                rows.append(old)
        if previous == [[str(v) if v is not None else "" for v in row] for row in rows]:
            return
    with atomic_text(path) as fh:
        csv.writer(fh).writerows(rows)


def _committed_result(record, simulation, uid, alpha_id, url):
    """Restore the first committed metrics, including turnover already in percent."""
    saved = record["params"]
    if ((alpha_id and record["alpha_id"] != alpha_id) or
            saved["code"].strip() != simulation["code"].strip() or
            _effective_settings(saved) != _effective_settings(simulation)):
        raise AmbiguousSimulation("Registry result conflicts with simulation identity")
    row = [record["metrics"][k] for k in SIM_CSV_HEADER[:13]] + [record["link"], saved["code"].strip()]
    return dict(uuid=uid, alpha_id=record["alpha_id"], simulation_url=url, simulation=simulation,
                status="done", row=row)


def _check_completed_identity(job, entry, simulation):
    uid, aid, row = entry["uuid"], entry["alpha_id"], entry["row"]
    _check_reference(job, uid, entry)
    expected = _effective_settings(simulation)
    if (alpha_id_from_link(row[13]) != aid or str(row[14]).strip() != simulation["code"].strip()
            or any(row[i] != expected[SIM_CSV_HEADER[i]] for i in (1, 2, 3, 4, 5, 12))):
        raise AmbiguousSimulation("Manifest row conflicts with simulation identity")
    if sum(_same_item(other, entry) for other in job["completed_rows"]) > 1:
        raise AmbiguousSimulation("Multiple completed rows for the same simulation")
    url = entry.get("simulation_url")
    for other in job.get("failed_items", []) + job.get("simulation_items", []):
        if not _same_item(other, entry):
            continue
        item = _resolved_item(job, other)
        if (item.get("state") == "ambiguous" or item.get("uuid") not in (None, uid)
                or item.get("alpha_id") not in (None, aid)
                or (url and item.get("simulation_url") and item["simulation_url"] != url)
                or not _simulation_params_by_uuid_or_alpha(job, dict(item, uuid=uid))):
            raise AmbiguousSimulation("Item conflicts with completed simulation")
        url = url or item.get("simulation_url")
    if url and not entry.get("simulation_url"):
        _check_reference(job, uid, dict(simulation_url=url))


def _mark_completed(job, entry):
    job["failed_items"] = [f for f in job.get("failed_items", []) if not _same_item(f, entry)]
    for item in job.get("simulation_items", []):
        if _same_item(item, entry):
            state = "recovered" if entry.get("recovered") else "done"
            item.update(uuid=entry["uuid"], state=state, alpha_id=entry["alpha_id"],
                        error=None, error_code=None, retryable=False, next_retry_at=None)
            if item.get("status") == "failed":
                item["status"] = "done"


def _refresh_after_success(job, recovered):
    _refresh_simulation_summary(job)
    if (recovered and job["fully_successful"]
            and job["status"] in ("failed", "running", "needs_reconcile", "login_expired")
            and not JobStore.is_stop_requested(job["id"])):
        job["status"] = job["summary"]["status"] = "done"
        job["auth_waiting"] = False
        job["error"] = None
    job["progress_message"] = f"Processed {job['processed_count']}/{job['total_count']}"


def _save_success(job_id, path, result, registry, verified, *, recovered=False, committed=False):
    row = result["row"]
    simulation = dict(result["simulation"], uuid=result["uuid"])
    job = JobStore.get(job_id)
    _check_reference(job, result["uuid"], result)
    if not committed:
        registry.record_simulation_row(row, job_id=job_id, params=simulation)
    entry = {k: v for k, v in result.items() if k != "simulation"}
    entry.update(recovered=recovered, result_status="done")

    def save(job):
        completed = job.setdefault("completed_rows", [])
        if any(old.get("uuid") == entry["uuid"] for old in completed):
            raise AmbiguousSimulation("Simulation already has a completed row")
        completed.append(entry)
        # The manifest may also contain disputed rows retained for review.
        _sync_results(path, [*verified, entry])
        job["result_file"] = path
        _mark_completed(job, entry)
        if recovered:
            job.setdefault("recovered_items", []).append(entry)
        _refresh_after_success(job, recovered)

    JobStore.mutate(job_id, save)
    verified.append(entry)
    return entry


def _resolved_item(job, item):
    item = dict(item)
    if item.get("row") and len(item["row"]) == len(SIM_CSV_HEADER):
        item["alpha_id"] = item.get("alpha_id") or alpha_id_from_link(item["row"][13])
        item["alpha"] = item.get("alpha") or item["row"][14]
    if not item.get("uuid"):
        param = _simulation_params_by_uuid_or_alpha(job, item)
        if param:
            item["uuid"] = param.get("uuid") or _uuid_mod.uuid5(
                _uuid_mod.NAMESPACE_URL, f"{job['id']}/legacy/{job['params']['params'].index(param)}").hex
    if item.get("simulation_url"):
        try:
            item["simulation_url"] = checked_simulation_url(item["simulation_url"])
        except (ValueError, TypeError):
            pass  # Report invalid URLs per item, after ambiguity checks.
    return item


def _reconcile_candidates(job, committed):
    groups = []
    completed = [_resolved_item(job, row) for row in job.get("completed_rows", [])]
    keys = ("uuid", "simulation_url", "alpha_id")
    sources = job.get("failed_items", []) + job.get("simulation_items", [])
    known = {i.get("uuid") for i in sources + completed}
    for uid, record in committed.items():
        if uid not in known:
            sources.append(dict(uuid=uid, alpha_id=record["alpha_id"], alpha=record["params"]["code"].strip()))
    for raw in sources:
        item = _resolved_item(job, raw)
        if isinstance(item.get("alpha"), str):
            item["alpha"] = item["alpha"].strip()
        matches = [g for g in groups if any(i.get(k) and i[k] == item.get(k) for i in g for k in keys)]
        group = [item]
        for match in matches:
            groups.remove(match)
            group.extend(match)
        groups.append(group)
    for group in groups:
        merged = {k: v for i in reversed(group) for k, v in i.items() if v is not None}
        conflicts = any(i.get("state") == "ambiguous" for i in group)
        conflicts |= any(any(i.get(k) and i[k] != merged.get(k) for i in group) for k in (*keys, "alpha"))
        simulation = _simulation_params_by_uuid_or_alpha(job, merged)
        if simulation:
            expected = _effective_settings(simulation)
            conflicts |= any(not isinstance(i.get("effective_settings", {}), dict) or any(
                i.get("effective_settings", {}).get(k, v) != v for k, v in expected.items()) for i in group)
        matches = [row for row in completed if any(merged.get(k) and merged[k] == row.get(k) for k in keys)]
        conflicts |= any(merged.get(k) and row.get(k) and merged[k] != row[k]
                         for row in matches for k in keys)
        if conflicts or not matches:
            yield merged, conflicts, len(group) - 1


def _repair_completed(job, path, registry, committed, buckets, *, recovered=True):
    completed = job.get("completed_rows", [])
    # Legacy rows can identify the same platform alpha only through their links.
    resolved = [_resolved_item(job, entry) for entry in completed]
    references = dict(job, completed_rows=resolved)
    repaired = list(completed)
    verified = []
    stale = []
    for index, item in enumerate(resolved):
        uid, aid = item.get("uuid"), item.get("alpha_id")
        row = item.get("row")
        simulation = _simulation_params_by_uuid_or_alpha(job, item)
        if not (uid and aid and simulation and row and len(row) == len(SIM_CSV_HEADER)):
            buckets["ambiguous"].append(dict(uuid=uid, reason="Unresolved completed simulation identity"))
            continue
        try:
            has_failure = any(_same_item(f, item) for f in job.get("failed_items", []))
            _check_completed_identity(references, item, simulation)
            if uid in committed:
                row = _committed_result(committed[uid], simulation, uid, aid, item.get("simulation_url"))["row"]
            else:
                registry.record_simulation_row(row, job_id=job["id"], params=dict(simulation, uuid=uid))
            repaired[index] = dict(completed[index], row=row, uuid=uid, alpha_id=aid)
            verified.append(repaired[index])
            if has_failure:
                stale.append(repaired[index])
        except AmbiguousSimulation as exc:
            buckets["ambiguous"].append(dict(uuid=uid, reason=str(exc)))
        except Exception as exc:
            buckets["errors"].append(dict(uuid=uid, reason="registry_repair", error=str(exc)))
    if not verified:
        return verified
    try:
        _sync_results(path, verified)
        if stale or repaired != completed or not job.get("result_file"):
            def repair(current):
                current.update(completed_rows=repaired, result_file=path)
                by_uid = {entry["uuid"]: entry for entry in verified}
                if current.get("recovered_items"):
                    current["recovered_items"] = [by_uid.get(r.get("uuid"), r) for r in current["recovered_items"]]
                for entry in stale:
                    _mark_completed(current, entry)
                if stale:
                    _refresh_after_success(current, recovered=recovered)
                else:
                    _refresh_simulation_summary(current)
            job.update(JobStore.mutate(job["id"], repair))
    except Exception as exc:
        buckets["errors"].append(dict(reason="result_repair", error=str(exc)))
    return verified


def simulate_reconcile(job_id: str, credentials_path: str = CREDS_PATH, progress_cb=None) -> dict:
    """Recover known submissions with GET only. Never authenticate or submit here."""
    with _execution_lease(job_id) as acquired:
        job = JobStore.get(job_id)
        if not job or job.get("type") != "simulate":
            return {"status": "error", "message": f"Simulation job {job_id} not found."}
        if not acquired or (job["status"] == "running" and _is_process_running(job.get("pid"))):
            return {"status": "error", "message": "Executor or reconcile is active.", "new_submissions": 0}
        return _reconcile_locked(job, credentials_path, progress_cb)


def _reconcile_locked(job, credentials_path, progress_cb):
    job_id = job["id"]
    path = job.get("result_file") or os.path.join(DATA_DIR, f"job_{job_id}_reconciled.csv")
    completed = job.get("completed_rows", [])
    old_links = set()
    if os.path.isfile(path):
        with open(path, encoding="utf-8", newline="") as fh:
            old_links = {r.get("link") for r in csv.DictReader(fh)}
    total = job.get("total_count") or len(job["params"]["params"])
    report = dict(status="ok", job_id=job_id, previously_completed=len(completed), total_count=total,
                  checked_count=0, duplicate_count=0, new_submissions=0)
    buckets = {key: [] for key in ("recovered", "skipped", "errors", "still_running",
                                    "ambiguous", "unresolved", "not_started")}
    session = None
    registry = get_registry()
    committed = registry.completed_simulations(job_id)
    verified = _repair_completed(job, path, registry, committed, buckets)
    candidates = list(_reconcile_candidates(job, committed))
    for item, conflict, duplicates in candidates:
        report["duplicate_count"] += duplicates
        url, alpha_id = item.get("simulation_url"), item.get("alpha_id")
        info = dict(uuid=item.get("uuid"), simulation_url=url, alpha_id=alpha_id)
        if not conflict and not (url or alpha_id or item.get("uuid") in committed):
            key = "not_started" if item.get("state") == "pending" else "unresolved"
            buckets[key].append(dict(info, reason=item.get("state") or "no_submission_reference"))
            continue
        simulation = _simulation_params_by_uuid_or_alpha(job, item)
        if conflict or not simulation:
            buckets["ambiguous"].append(dict(info, reason="conflicting or non-unique identity/settings"))
            continue
        uid = item.get("uuid") or simulation.get("uuid") or _uuid_mod.uuid5(
            _uuid_mod.NAMESPACE_URL, f"{job_id}/{url or alpha_id}").hex
        info["uuid"] = uid
        code = simulation["code"].strip()
        try:
            if url:
                url = checked_simulation_url(url)
            if uid in committed:
                result = _committed_result(committed[uid], simulation, uid, alpha_id, url)
                buckets["recovered"].append(_save_success(job_id, path, result, registry, verified,
                                                           recovered=True, committed=True))
                continue
            if session is None:
                saved = load_persisted_session(job["params"].get("credentials_path", credentials_path))
                if saved is None:
                    buckets["skipped"].append(dict(info, reason="auth_required"))
                    continue
                session = CLISimulationSession(existing_session=saved, job_id=job_id,
                                               output_csv=path, progress_cb=progress_cb)
            report["checked_count"] += 1
            if not alpha_id:
                response = session._get_result(url)
                response.raise_for_status()
                payload = response.json()
                status = str(payload.get("status", "")).upper()
                alpha_id = payload.get("alpha") if status not in SIMULATION_ERROR_STATUSES else None
                info.update(alpha_id=alpha_id, status=status, progress=payload.get("progress"),
                            last_poll_status=response.status_code, last_poll_at=_now_iso(),
                            last_progress=payload.get("progress"))
                running = not alpha_id and status not in SIMULATION_DONE_STATUSES | SIMULATION_ERROR_STATUSES
                session._record_poll_state(uid, code, simulation_url=url, http_status=response.status_code,
                                           simulation_status=status, progress=payload.get("progress"),
                                           alpha_id=alpha_id, state="polling" if running else "reconcile")
                if not alpha_id or status in SIMULATION_ERROR_STATUSES:
                    info["reason"] = "still_running" if running else "no_successful_alpha"
                    buckets["skipped"].append(info)
                    if running:
                        buckets["still_running"].append(info)
                    continue
            result = session._fetch_alpha_row(alpha_id, simulation, row_uuid=uid, simulation_url=url,
                                              reconcile=True)
            if result.get("status") != "done":
                raise ValueError(result["error"])
            info.update(result, alpha=code, previous_error=item.get("error"),
                        csv_appended=result["row"][13] not in old_links)
            buckets["recovered"].append(_save_success(job_id, path, info, registry, verified, recovered=True))
        except AmbiguousSimulation as exc:
            buckets["ambiguous"].append(dict(info, reason=str(exc)))
        except Exception as exc:
            http = getattr(getattr(exc, "response", None), "status_code", None)
            reason = ("auth_required" if http == 401 else "retryable" if
                      http in SIMULATION_TRANSIENT_POLL_STATUSES | {429} or
                      isinstance(exc, (requests.Timeout, requests.ConnectionError)) else "error")
            failure = dict(info, reason=reason, http_status=http, error=str(exc))
            buckets["errors" if reason == "error" else "skipped"].append(failure)
            if session and reason != "error":
                session._set_item_state(uid, code, state=reason, error_code=reason, http_status=http,
                                        simulation_url=url, alpha_id=alpha_id)

    missing = max(0, total - len(completed) - len(candidates))
    buckets["unresolved"].extend({"reason": "legacy_missing_state"} for _ in range(missing))
    for key, items in buckets.items():
        report[key] = items
        report[("error" if key == "errors" else key) + "_count"] = len(items)
    report["job"] = JobStore.get(job_id)
    report["completed_count"] = len(report["job"].get("completed_rows", []))
    return report


def simulate_list(statuses: Optional[list[str]] = None,
                  limit: Optional[int] = None,
                  summary: bool = False) -> List[dict]:
    """List simulation jobs, optionally filtered and summarized."""
    jobs = JobStore.list_jobs("simulate")
    if statuses:
        wanted = {str(status).strip().lower() for status in statuses if str(status).strip()}
        jobs = [job for job in jobs if str(job.get("status") or "").lower() in wanted]
    if limit is not None:
        jobs = jobs[:max(int(limit), 0)]
    if summary:
        return [simulation_job_summary(job) for job in jobs]
    return jobs


# ---------------------------------------------------------------------------
# Alpha registry service
# ---------------------------------------------------------------------------

def sync_active(credentials_path=CREDS_PATH):
    """Publish only a complete, consistent ACTIVE listing. Keep the previous snapshot on errors."""
    session = load_persisted_session(credentials_path)
    if session is None:
        return dict(status="error", message="A saved session is required.")
    ids = set()
    count = None
    try:
        while count is None or len(ids) < count:
            r = session.get(f"{BRAIN_API_BASE}/users/self/alphas", timeout=30,
                            params=dict(status="ACTIVE", limit=100, offset=len(ids)))
            r.raise_for_status()
            body = r.json()
            if count is None:
                count = body["count"]
            if type(count) is not int or count < 0 or count != body["count"]:
                raise ValueError("Inconsistent active count")
            rows = body["results"]
            if not isinstance(rows, list) or (not rows and len(ids) < count):
                raise ValueError("Incomplete active page")
            for row in rows:
                uid = row["id"]
                if row["status"] != "ACTIVE" or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", uid) or uid in ids:
                    raise ValueError("Invalid or duplicate active alpha")
                ids.add(uid)
            if len(ids) > count:
                raise ValueError("Invalid active count")
    except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
        return dict(status="error", message=f"Active sync failed: {exc}")
    return dict(status="ok", **get_registry().save_active(ids))


def alpha_list(status: Optional[str] = None,
               source: Optional[str] = None,
               min_sharpe: Optional[float] = None,
               min_fitness: Optional[float] = None,
               limit: int = 50) -> List[dict]:
    """List alpha records from the SQLite registry."""
    return get_registry().list_alphas(
        status=status,
        source=source,
        min_sharpe=min_sharpe,
        min_fitness=min_fitness,
        limit=limit,
    )


def alpha_show(identifier: str) -> Optional[dict]:
    """Return a single alpha by hash or WQ alpha ID."""
    return get_registry().get_alpha(identifier)


def alpha_history(identifier: str) -> Optional[dict]:
    """Return an alpha plus simulation and event history."""
    return get_registry().history(identifier)


def alpha_pnl(identifier: str, *, output_path: Optional[str] = None,
              output_format: str = "json", include_records: bool = False,
              credentials_path: str = CREDS_PATH) -> dict:
    """Fetch and persist the daily PnL recordset for one WQ alpha."""
    resolved = _resolve_alpha_pnl_identifier(identifier)
    alpha_id = resolved.get("alpha_id")
    alpha_hash = resolved.get("alpha_hash")
    if not alpha_id:
        return {"status": "error", "message": "Alpha ID is required."}

    output_format = (output_format or "json").lower()
    if output_format not in {"json", "csv"}:
        return {"status": "error", "message": f"Unsupported PnL output format: {output_format}"}

    session = CLISimulationSession(credentials_path=credentials_path)
    if session.login_expired:
        return {
            "status": "error",
            "message": "WQ Brain login is not available. Run auth login-status or auth login first.",
        }

    url = f"{BRAIN_API_BASE}/alphas/{alpha_id}/recordsets/pnl"
    try:
        response = _request_with_rate_limit_retry(
            session,
            "get",
            url,
            timeout=30,
            retry_context=f"alpha-pnl:{alpha_id}",
        )
        if response.status_code == 401:
            clear_login_state()
            _notify_login_issue(
                "Alpha PnL fetch requires a fresh login.",
                f"GET {url} returned HTTP 401.",
                cooldown_key="alpha-pnl-login-expired",
            )
            return {
                "status": "error",
                "message": "WQ Brain session expired. Run auth login to refresh it.",
                "alpha_id": alpha_id,
            }
        if response.status_code == 404:
            return {
                "status": "error",
                "message": f"PnL recordset not found for alpha {alpha_id}.",
                "alpha_id": alpha_id,
            }
        response.raise_for_status()
        payload = response.json()
    except requests.exceptions.Timeout:
        return {"status": "error", "message": "Alpha PnL request timed out.", "alpha_id": alpha_id}
    except requests.exceptions.RequestException as exc:
        return {"status": "error", "message": f"Alpha PnL request failed: {exc}", "alpha_id": alpha_id}
    except ValueError as exc:
        return {"status": "error", "message": f"Alpha PnL response was not valid JSON: {exc}", "alpha_id": alpha_id}

    try:
        saved_path = _write_alpha_pnl_payload(
            alpha_id,
            payload,
            output_path=output_path,
            output_format=output_format,
        )
    except OSError as exc:
        return {"status": "error", "message": f"Unable to write alpha PnL file: {exc}", "alpha_id": alpha_id}
    except ValueError as exc:
        return {"status": "error", "message": str(exc), "alpha_id": alpha_id}

    records = payload.get("records") or []
    result = {
        "status": "ok",
        "alpha_id": alpha_id,
        "alpha_hash": alpha_hash,
        "record_count": len(records),
        "schema_fields": _alpha_pnl_headers(payload),
        "output_file": saved_path,
        "source_url": url,
        "first_record": records[0] if records else None,
        "last_record": records[-1] if records else None,
    }
    if include_records:
        result["schema"] = payload.get("schema")
        result["records"] = records
    return result


def _pnl_differences(series):
    dates = sorted(series)
    return {(a, b): series[b] - series[a] for a, b in zip(dates, dates[1:])}


def alpha_correlation(identifier: str, targets: List[str], *, field: str = "pnl", transform=None,
                      target_scope=None,
                      min_overlap: int = 2, refresh_pnl: bool = False,
                      credentials_path: str = CREDS_PATH) -> dict:
    """Compute Pearson correlation between one alpha's daily PnL and target alphas."""
    clean_targets = [str(target or "").strip() for target in targets or [] if str(target or "").strip()]
    snapshot = None
    if target_scope == "active":
        if clean_targets:
            return dict(status="error", message="Use explicit targets or active scope separately.")
        snapshot = get_registry().active_snapshot()
        if not snapshot:
            return dict(status="error", message="Sync active alphas first.")
        base_id = _resolve_alpha_pnl_identifier(identifier)["alpha_id"]
        clean_targets = [i["alpha_id"] for i in snapshot["items"] if i["alpha_id"] != base_id]
    if not clean_targets:
        return {"status": "error", "message": "At least one target alpha ID is required."}
    try:
        min_overlap = int(min_overlap)
    except (TypeError, ValueError):
        return {"status": "error", "message": "min_overlap must be an integer."}
    if min_overlap < 2:
        return {"status": "error", "message": "min_overlap must be at least 2."}

    field = str(field or "pnl").strip() or "pnl"
    transform = transform or ("diff" if field == "pnl" else "raw")
    if transform not in ("diff", "raw"):
        return dict(status="error", message="Unknown transform")
    base = _load_or_fetch_alpha_pnl_payload(
        identifier,
        credentials_path=credentials_path,
        refresh_pnl=refresh_pnl,
    )
    if str(base.get("status", "")).lower() == "error":
        return {
            "status": "error",
            "message": base.get("message") or "Unable to load base alpha PnL.",
            "base_identifier": str(identifier or "").strip(),
        }

    try:
        base_series, base_skipped = _alpha_pnl_series_by_date(base["payload"], field=field)
    except ValueError as exc:
        return {
            "status": "error",
            "message": f"Unable to parse base alpha PnL: {exc}",
            "base_identifier": base.get("identifier"),
            "base_alpha_id": base.get("alpha_id"),
            "field": field,
        }
    if len(base_series) < min_overlap:
        return {
            "status": "error",
            "message": (
                f"Base alpha has only {len(base_series)} usable {field!r} records; "
                f"min_overlap is {min_overlap}."
            ),
            "base_identifier": base.get("identifier"),
            "base_alpha_id": base.get("alpha_id"),
            "field": field,
        }

    left_series = _pnl_differences(base_series) if transform == "diff" else base_series
    correlations: List[dict] = []
    for target in clean_targets:
        target_payload = _load_or_fetch_alpha_pnl_payload(
            target,
            credentials_path=credentials_path,
            refresh_pnl=refresh_pnl,
        )
        row = {
            "target_identifier": target,
            "target_alpha_id": target_payload.get("alpha_id"),
            "target_alpha_hash": target_payload.get("alpha_hash"),
            "target_pnl_source": target_payload.get("source"),
            "status": "ok",
        }
        if str(target_payload.get("status", "")).lower() == "error":
            row.update({
                "status": "error",
                "message": target_payload.get("message") or "Unable to load target alpha PnL.",
            })
            correlations.append(row)
            continue

        try:
            target_series, target_skipped = _alpha_pnl_series_by_date(
                target_payload["payload"],
                field=field,
            )
        except ValueError as exc:
            row.update({"status": "error", "message": str(exc)})
            correlations.append(row)
            continue

        right_series = _pnl_differences(target_series) if transform == "diff" else target_series
        intervals = sorted(left_series.keys() & right_series.keys())
        overlap_dates = [end for start, end in intervals] if transform == "diff" else intervals
        overlap_count = len(overlap_dates)
        row.update({
            "base_record_count": len(base_series),
            "target_record_count": len(target_series),
            "base_skipped_record_count": base_skipped,
            "target_skipped_record_count": target_skipped,
            "overlap_count": overlap_count,
            "first_overlap_date": overlap_dates[0] if overlap_dates else None,
            "last_overlap_date": overlap_dates[-1] if overlap_dates else None,
        })
        if overlap_count < min_overlap:
            row.update({
                "status": "error",
                "message": f"Only {overlap_count} overlapping dates; min_overlap is {min_overlap}.",
            })
            correlations.append(row)
            continue

        left = [left_series[key] for key in intervals]
        right = [right_series[key] for key in intervals]
        correlation = _pearson_correlation(left, right)
        if correlation is None:
            row.update({
                "status": "error",
                "message": "Correlation is undefined because one series has zero variance.",
            })
            correlations.append(row)
            continue

        row["correlation"] = correlation
        correlations.append(row)

    computed_count = sum(1 for row in correlations if row.get("status") == "ok")
    failed_count = len(correlations) - computed_count
    return {
        "status": "ok",
        "base_identifier": base.get("identifier"),
        "base_alpha_id": base.get("alpha_id"),
        "base_alpha_hash": base.get("alpha_hash"),
        "base_resolved_by": base.get("resolved_by"),
        "base_pnl_source": base.get("source"),
        "base_record_count": len(base_series),
        "base_skipped_record_count": base_skipped,
        "field": field,
        "transform": transform,
        "active_snapshot_id": (snapshot or {}).get("snapshot_id"),
        "active_fetched_at": (snapshot or {}).get("fetched_at"),
        "min_overlap": min_overlap,
        "target_count": len(clean_targets),
        "computed_count": computed_count,
        "failed_count": failed_count,
        "correlations": correlations,
    }


def alpha_promote(identifier: str, reason: Optional[str] = None) -> Optional[dict]:
    """Mark an alpha as promoted and append an event."""
    return get_registry().promote(identifier, reason=reason)


def alpha_reject(identifier: str, reason: str) -> Optional[dict]:
    """Mark an alpha as rejected and append an event."""
    return get_registry().reject(identifier, reason=reason)


# ---------------------------------------------------------------------------
# Evolution service
# ---------------------------------------------------------------------------

def _parse_placeholders(template: str) -> List[str]:
    return list(dict.fromkeys(re.findall(r'\{(\w+)\}', template)))


def _render_candidate(template: str, candidate: Dict[str, str]) -> str:
    result = template
    for k, v in candidate.items():
        result = result.replace(f'{{{k}}}', str(v))
    return result


def _candidate_key(candidate: Dict[str, str]) -> tuple:
    return tuple(sorted(candidate.items()))


def _hamming_diversity(candidate: Dict[str, str], population: List[Dict[str, str]]) -> float:
    if len(population) <= 1:
        return 1.0
    keys = list(candidate.keys())
    if not keys:
        return 0.0
    total = 0.0
    for other in population:
        if other is candidate:
            continue
        diffs = sum(1 for k in keys if candidate.get(k) != other.get(k))
        total += diffs / len(keys)
    return total / (len(population) - 1)


def _uniqueness(candidate: Dict[str, str], population: List[Dict[str, str]]) -> float:
    key  = _candidate_key(candidate)
    dups = sum(1 for c in population if _candidate_key(c) == key) - 1
    return max(0.0, 1.0 - dups * 0.5)


def _normalize_code(code: str) -> str:
    return ' '.join(code.split())


def evolution_run(template: str, pools: Dict[str, List[str]],
                  pop_size: int = 40, generations: int = 10,
                  mutation_rate: float = 0.4,
                  diversity_weight: float = 0.7,
                  top_k: int = 20,
                  seed_population: Optional[List[Dict[str, str]]] = None,
                  known_real_fitness: Optional[Dict[tuple, float]] = None,
                  progress_cb=None) -> List[dict]:
    """
    Run the evolution engine and return top-k unique candidates as dicts.

    Each result contains score, code and candidate.
    """
    placeholders = _parse_placeholders(template)
    active       = [p for p in placeholders if p in pools]

    if not active:
        code = _eliminate_dead_code(template)
        return [{"score": 1.0, "code": code, "candidate": {}}]

    pop_size    = max(pop_size, 4)
    parent_num  = max(2, int(pop_size * 0.3))
    known_rf    = dict(known_real_fitness or {})

    def _random_cand():
        return {p: __import__("random").choice(pools[p]) for p in active}

    import random

    def _initial_pop():
        all_combos = list(itertools.product(*[pools[p] for p in active]))
        if len(all_combos) <= pop_size:
            pop = [dict(zip(active, c)) for c in all_combos]
            while len(pop) < pop_size:
                pop.append(_random_cand())
        else:
            sampled = random.sample(all_combos, pop_size)
            pop = [dict(zip(active, c)) for c in sampled]
        return pop

    def _fitness(cand, pop):
        div   = _hamming_diversity(cand, pop)
        uniq  = _uniqueness(cand, pop)
        struct = diversity_weight * div + (1.0 - diversity_weight) * uniq
        real  = known_rf.get(_candidate_key(cand))
        if real is None:
            return struct
        return 0.65 * real + 0.35 * struct

    def _score_pop(pop):
        scored = [(_fitness(c, pop), c) for c in pop]
        scored.sort(key=lambda x: -x[0])
        return scored

    def _crossover(p1, p2):
        n = len(active)
        if n <= 1:
            return p1.copy()
        split = random.randint(1, n - 1)
        return {ph: (p1[ph] if i < split else p2[ph]) for i, ph in enumerate(active)}

    def _mutate(cand):
        mutant = cand.copy()
        for ph in active:
            if random.random() < mutation_rate:
                mutant[ph] = random.choice(pools[ph])
        return mutant

    # Build population
    if seed_population:
        population = [
            {p: c[p] for p in active}
            for c in seed_population if all(p in c for p in active)
        ]
        while len(population) < pop_size:
            population.append(_random_cand())
        population = population[:pop_size]
    else:
        population = _initial_pop()

    for gen in range(generations):
        scored  = _score_pop(population)
        parents = [c for _, c in scored[:parent_num]]
        kids    = []
        attempts = 0
        while len(kids) < pop_size - len(parents) and attempts < pop_size * 20:
            if len(parents) < 2:
                child = _mutate(parents[0])
            else:
                p1, p2 = random.sample(parents, 2)
                child  = _mutate(_crossover(p1, p2))
            kids.append(child)
            attempts += 1
        population = (parents + kids)[:pop_size]
        if progress_cb:
            progress_cb(gen + 1, generations)

    scored = _score_pop(population)
    seen:  set = set()
    results = []
    for score, cand in scored:
        key = _candidate_key(cand)
        if key not in seen:
            seen.add(key)
            code = _render_candidate(template, cand)
            code = _eliminate_dead_code(code)
            results.append({"score": round(score, 6), "code": code, "candidate": cand})
        if len(results) >= top_k:
            break
    return results


def _run_or_wait_for_simulation_job(job_id: str,
                                    *,
                                    parent_job_id: Optional[str] = None,
                                    progress_cb=None,
                                    progress_prefix: str = "",
                                    poll_seconds: float = 5.0) -> dict:
    """
    Run a child simulation, or wait if the persistent worker claimed it first.

    The worker can observe a newly-created pending job before auto-run calls
    simulate_run(). In that race, simulate_run() returns a service-level
    ``status=error`` because the job is already running, while the actual
    simulation remains active in JobStore. Treat JobStore as authoritative.
    """

    def _emit(message: str):
        if progress_cb:
            progress_cb(f"{progress_prefix}{message}" if progress_prefix else message)

    def _current_job() -> dict:
        return simulate_status(job_id) or {
            "status": "error",
            "message": f"Simulation job {job_id} not found.",
        }

    def _wait_for_terminal() -> dict:
        last_message = None
        wait_started_at = time.monotonic()
        while True:
            job = _current_job()
            status = job.get("status")
            if status not in ("pending", "running"):
                return job

            if parent_job_id and JobStore.is_stop_requested(parent_job_id):
                simulate_stop(job_id)

            if job.get("auth_waiting"):
                message = (
                    f"Simulation job {job_id} is waiting for WQ session refresh. "
                    "Use Telegram /refresh; the running job can resume after login."
                )
                _emit(message)
                paused_job = dict(job)
                paused_job["status"] = "auth_waiting"
                paused_job["message"] = message
                return paused_job

            if status == "running":
                updated_age = _seconds_since_iso(job.get("updated_at"))
                pid = job.get("pid")
                if (
                    pid
                    and not _is_process_running(pid)
                    and updated_age is not None
                    and updated_age >= SIMULATION_JOB_WAIT_STALE_SECONDS
                ):
                    message = (
                        f"Simulation job {job_id} is stale: pid={pid} is not running "
                        f"and updated_at is {_format_seconds(updated_age)} old."
                    )
                    JobStore.update(job_id, status="failed", error=message, progress_message=message)
                    stale_job = _current_job()
                    _emit(message)
                    return stale_job

            if time.monotonic() - wait_started_at >= SIMULATION_JOB_WAIT_TIMEOUT_SECONDS:
                message = (
                    f"Timed out waiting for simulation job {job_id} after "
                    f"{_format_seconds(SIMULATION_JOB_WAIT_TIMEOUT_SECONDS)}."
                )
                _emit(message)
                timeout_job = dict(job)
                timeout_job["status"] = "wait_timeout"
                timeout_job["message"] = message
                return timeout_job

            message = job.get("progress_message") or f"Simulation job {job_id}: {status}"
            if message != last_message:
                _emit(message)
                last_message = message
            time.sleep(max(float(poll_seconds), 0.1))

    result = simulate_run(job_id, progress_cb=progress_cb)
    result_status = (result or {}).get("status")
    if result_status != "error":
        if result_status in ("pending", "running"):
            return _wait_for_terminal()
        return result or _current_job()

    current = _current_job()
    current_status = current.get("status")
    if current_status in ("pending", "running"):
        _emit(current.get("progress_message") or f"Simulation job {job_id} is {current_status}; waiting.")
        return _wait_for_terminal()
    if current_status in ("done", "failed", "stopped"):
        return current
    return result or current


def _claim_evolution_job(job_id, **fields):
    """Check the pending state under the same lock as cancellation."""
    def claim(job):
        if job.get("type") != "evolution" or job.get("status") != "pending":
            raise ValueError(f"Expected a pending evolution job, got {job.get('type')} ({job.get('status')}).")
        if JobStore.is_stop_requested(job_id):
            job.update(status="stopped", stop_reason="user")
        else:
            job.update(status="running", pid=os.getpid(), **fields)

    try:
        job = JobStore.mutate(job_id, claim)
    except ValueError as exc:
        return {"status": "error", "message": str(exc)}
    return job or {"status": "error", "message": f"Job {job_id} not found."}


def evolution_auto_run(template: str, pools: Dict[str, List[str]],
                       rounds: int = 3,
                       pop_size: int = 40, generations: int = 10,
                       mutation_rate: float = 0.4,
                       diversity_weight: float = 0.7,
                       top_k: int = 20,
                       credentials_path: str = CREDS_PATH,
                       sim_params: Optional[Dict[str, object]] = None,
                       progress_cb=None,
                       job_id: Optional[str] = None) -> dict:
    """
    Run a closed loop:
      evolution -> simulation -> backtest-style fitness feedback -> next round
    """
    sim_defaults = {
        "decay": 4,
        "delay": 1,
        "neutralization": "SUBINDUSTRY",
        "region": "USA",
        "truncation": 0.08,
        "universe": "TOP3000",
    }
    if sim_params:
        sim_defaults.update(sim_params)

    seed_population: Optional[List[Dict[str, str]]] = None
    known_real_fitness: Dict[tuple, float] = {}
    history: List[dict] = []
    final_candidates: List[dict] = []
    final_status = "ok"
    final_error: Optional[str] = None
    tracked_job_id = job_id or JobStore.create("evolution", {
        "mode": "auto-run",
        "template": template,
        "pools": pools,
        "rounds": rounds,
        "pop_size": pop_size,
        "generations": generations,
        "mutation_rate": mutation_rate,
        "diversity_weight": diversity_weight,
        "top_k": top_k,
        "credentials_path": credentials_path,
        "sim_params": sim_defaults,
    })
    job = _claim_evolution_job(
        tracked_job_id,
        progress_message=f"Auto-run starting: 0/{max(1, rounds)} rounds complete.",
        rounds_total=max(1, rounds),
        rounds_completed=0,
        history=[],
    )
    if job["status"] != "running":
        return job

    def _update_tracked_job(**kwargs):
        if tracked_job_id:
            JobStore.update(tracked_job_id, **kwargs)

    try:
        for round_idx in range(1, max(1, rounds) + 1):
            if JobStore.is_stop_requested(tracked_job_id):
                final_status = "stopped"
                final_error = "Stop requested"
                break

            if progress_cb:
                progress_cb(f"[auto-run] Evolution round {round_idx}/{rounds}")
            _update_tracked_job(
                progress_message=f"Auto-run round {round_idx}/{max(1, rounds)}: evolving candidates.",
                current_round=round_idx,
                current_phase="evolution",
                rounds_completed=len(history),
                history=history,
            )

            def _evolution_progress(gen, total):
                if progress_cb:
                    progress_cb(f"[auto-run] round {round_idx}: generation {gen}/{total}")
                _update_tracked_job(
                    progress_message=(
                        f"Auto-run round {round_idx}/{max(1, rounds)}: "
                        f"generation {gen}/{total}."
                    ),
                    current_generation=gen,
                    generations_total=total,
                )

            candidates = evolution_run(
                template=template,
                pools=pools,
                pop_size=pop_size,
                generations=generations,
                mutation_rate=mutation_rate,
                diversity_weight=diversity_weight,
                top_k=top_k,
                seed_population=seed_population,
                known_real_fitness=known_real_fitness,
                progress_cb=_evolution_progress,
            )
            final_candidates = candidates
            if not candidates:
                history.append({
                    "round": round_idx,
                    "candidate_count": 0,
                    "simulation_job_id": None,
                    "matched_results": 0,
                    "top_results": [],
                })
                break

            if JobStore.is_stop_requested(tracked_job_id):
                final_status = "stopped"
                final_error = "Stop requested"
                break

            round_params: List[dict] = []
            candidate_by_code: Dict[str, Dict[str, str]] = {}
            for item in candidates:
                strategy = dict(sim_defaults)
                strategy["code"] = item["code"]
                round_params.append(strategy)
                candidate_by_code[_normalize_code(item["code"])] = item["candidate"]

            sim_job_id = simulate_enqueue(
                round_params,
                credentials_path=credentials_path,
                executor="parent",
                owner_job_id=tracked_job_id,
            )
            if progress_cb:
                progress_cb(f"[auto-run] round {round_idx}: simulate job {sim_job_id}")
            _update_tracked_job(
                progress_message=(
                    f"Auto-run round {round_idx}/{max(1, rounds)}: "
                    f"simulation job {sim_job_id} running."
                ),
                current_phase="simulation",
                current_simulation_job_id=sim_job_id,
            )

            def _simulation_progress(msg):
                if progress_cb:
                    progress_cb(f"[auto-run] round {round_idx}: {msg}")
                _update_tracked_job(
                    progress_message=f"Auto-run round {round_idx}/{max(1, rounds)}: {msg}",
                    current_simulation_job_id=sim_job_id,
                )

            sim_job = _run_or_wait_for_simulation_job(
                sim_job_id,
                parent_job_id=tracked_job_id,
                progress_cb=_simulation_progress,
            )
            sim_status = (sim_job or {}).get("status")
            if sim_status != "done":
                final_status = sim_status or "failed"
                final_error = (
                    (sim_job or {}).get("error")
                    or (sim_job or {}).get("message")
                    or f"Simulation job {sim_job_id} ended with status {sim_status}."
                )
                history.append({
                    "round": round_idx,
                    "candidate_count": len(candidates),
                    "simulation_job_id": sim_job_id,
                    "simulation_status": sim_status,
                    "matched_results": 0,
                    "top_results": final_candidates[:min(5, len(final_candidates))],
                    "error": final_error,
                })
                break

            sim_output = simulate_results(sim_job_id, limit=max(1000, top_k * 5)) or {}
            rows = sim_output.get("rows", [])

            matched: List[Tuple[float, Dict[str, str], dict]] = []
            next_known_real_fitness: Dict[tuple, float] = {}
            row_by_code: Dict[str, dict] = {}
            for row in rows:
                code = str(row.get("code", "")).strip()
                if not code:
                    continue
                norm_code = _normalize_code(code)
                candidate = candidate_by_code.get(norm_code)
                if candidate is None:
                    continue
                score = _compute_composite_score(row)
                matched.append((score, candidate, row))
                next_known_real_fitness[_candidate_key(candidate)] = score
                row_by_code[norm_code] = row

            matched.sort(key=lambda x: -x[0])
            if not matched:
                final_status = "failed"
                final_error = f"Simulation job {sim_job_id} produced no feedback rows for evolution."
                history.append({
                    "round": round_idx,
                    "candidate_count": len(candidates),
                    "simulation_job_id": sim_job_id,
                    "simulation_status": sim_status,
                    "matched_results": 0,
                    "top_results": final_candidates[:min(5, len(final_candidates))],
                    "error": final_error,
                })
                break

            seed_population = [candidate for _, candidate, _ in matched[:max(2, min(top_k, pop_size))]]
            known_real_fitness = next_known_real_fitness

            for item in final_candidates:
                matched_row = row_by_code.get(_normalize_code(item["code"]))
                if matched_row is not None:
                    item["real_fitness"] = round(_compute_composite_score(matched_row), 6)
                    item["simulation"] = {
                        "passed": matched_row.get("passed"),
                        "sharpe": matched_row.get("sharpe"),
                        "fitness": matched_row.get("fitness"),
                        "turnover": matched_row.get("turnover"),
                        "subsharpe": matched_row.get("subsharpe"),
                        "link": matched_row.get("link"),
                    }

            history.append({
                "round": round_idx,
                "candidate_count": len(candidates),
                "simulation_job_id": sim_job_id,
                "matched_results": len(matched),
                "top_results": final_candidates[:min(5, len(final_candidates))],
            })
            _update_tracked_job(
                progress_message=(
                    f"Auto-run round {round_idx}/{max(1, rounds)} complete: "
                    f"{len(matched)} matched feedback row(s)."
                ),
                current_phase="feedback",
                rounds_completed=len(history),
                history=history,
                final_results=final_candidates,
            )
    except Exception as exc:
        final_status = "failed"
        final_error = str(exc)
        _update_tracked_job(status="failed", error=final_error, progress_message=final_error)
        raise

    summary = {
        "job_id": tracked_job_id,
        "status": final_status,
        "rounds_completed": len(history),
        "history": history,
        "final_results": final_candidates,
        "error": final_error,
    }
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    result_file = os.path.join(CLI_STATE_DIR, f"evo_{tracked_job_id}_{ts}.json")
    with open(result_file, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, ensure_ascii=False, indent=2)
    job_status = "done" if final_status == "ok" else final_status
    _update_tracked_job(
        status=job_status,
        error=final_error,
        result_file=result_file,
        progress_message=(
            f"Auto-run finished: status={final_status} "
            f"rounds_completed={len(history)}/{max(1, rounds)}."
        ),
        rounds_completed=len(history),
        history=history,
        final_results=final_candidates,
    )
    return summary


def evolution_run_job(job_id: str, progress_cb=None) -> dict:
    """Execute a queued evolution job synchronously."""
    job = _claim_evolution_job(job_id)
    if job["status"] != "running":
        return job
    p = job["params"]

    def _pcb(gen, total):
        msg = f"Generation {gen}/{total}"
        if progress_cb:
            progress_cb(msg)
        else:
            print(f"[evolution] {msg}", file=sys.stderr)
        # Check stop
        if JobStore.is_stop_requested(job_id):
            raise RuntimeError("Stop requested")

    try:
        results = evolution_run(
            template          = p["template"],
            pools             = p["pools"],
            pop_size          = p.get("pop_size", 40),
            generations       = p.get("generations", 10),
            mutation_rate     = p.get("mutation_rate", 0.4),
            diversity_weight  = p.get("diversity_weight", 0.7),
            top_k             = p.get("top_k", 20),
            seed_population   = p.get("seed_population"),
            known_real_fitness= p.get("known_real_fitness"),
            progress_cb       = _pcb,
        )
        ts          = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        result_file = os.path.join(CLI_STATE_DIR, f"evo_{job_id}_{ts}.json")
        with open(result_file, "w", encoding="utf-8") as fh:
            json.dump(results, fh, ensure_ascii=False, indent=2)
        JobStore.update(job_id, status="done", result_file=result_file)
    except RuntimeError as exc:
        if "Stop requested" in str(exc):
            JobStore.update(job_id, status="stopped")
        else:
            JobStore.update(job_id, status="failed", error=str(exc))
    except Exception as exc:
        JobStore.update(job_id, status="failed", error=str(exc))

    return JobStore.get(job_id)


def evolution_from_backtest(template: str, pools: Dict[str, List[str]],
                             backtest_csv: str, top_seed: int = 10,
                             pop_size: int = 40, generations: int = 10,
                             top_k: int = 20,
                             data_dir: str = DATA_DIR) -> dict:
    """
    Load backtest CSV, match to template+pools candidates, seed evolution from
    best performers, run evolution, and return results.
    """
    df = backtest_load(backtest_csv, data_dir)
    if df is None:
        return {"status": "error", "message": f"Backtest file '{backtest_csv}' not found."}

    if "code" not in df.columns:
        return {"status": "error", "message": "Backtest CSV missing 'code' column."}

    # Build norm_code index of backtest rows
    csv_index: Dict[str, dict] = {}
    for _, row in df.iterrows():
        code = str(row.get("code", "")).strip()
        if code:
            csv_index[_normalize_code(code)] = row.to_dict()

    # Enumerate pool combos, find matches
    placeholders = _parse_placeholders(template)
    active       = [p for p in placeholders if p in pools]
    matched: List[Tuple[float, Dict[str, str], str]] = []
    seen_norm: set = set()

    all_combos = list(itertools.product(*[pools[p] for p in active]))
    if len(all_combos) > 20_000:
        import random
        all_combos = random.sample(all_combos, 20_000)

    for combo in all_combos:
        cand = dict(zip(active, combo))
        code = _render_candidate(template, cand)
        norm = _normalize_code(code)
        if norm in csv_index and norm not in seen_norm:
            seen_norm.add(norm)
            score = _compute_composite_score(csv_index[norm])
            matched.append((score, cand, code))

    matched.sort(key=lambda x: -x[0])
    seeds         = [c for _, c, _ in matched[:top_seed]]
    known_rf_map  = {_candidate_key(c): s for s, c, _ in matched}

    results = evolution_run(
        template         = template,
        pools            = pools,
        pop_size         = pop_size,
        generations      = generations,
        top_k            = top_k,
        seed_population  = seeds,
        known_real_fitness = known_rf_map,
    )
    return {
        "status":   "ok",
        "matched":  len(matched),
        "seeds":    len(seeds),
        "results":  results,
    }


def evolution_enqueue(template: str, pools: Dict[str, List[str]],
                      pop_size: int = 40, generations: int = 10,
                      mutation_rate: float = 0.4,
                      diversity_weight: float = 0.7,
                      top_k: int = 20,
                      seed_population: Optional[List[dict]] = None,
                      known_real_fitness: Optional[dict] = None) -> str:
    """Create a queued evolution job and return job_id."""
    return JobStore.create("evolution", {
        "template":           template,
        "pools":              pools,
        "pop_size":           pop_size,
        "generations":        generations,
        "mutation_rate":      mutation_rate,
        "diversity_weight":   diversity_weight,
        "top_k":              top_k,
        "seed_population":    seed_population,
        "known_real_fitness": known_real_fitness,
    })


def evolution_status(job_id: str) -> Optional[dict]:
    job = JobStore.get(job_id)
    if job is not None:
        return job
    if job_id.startswith("proc-"):
        for process_job in _running_evolution_auto_run_process_jobs([]):
            if process_job.get("id") == job_id:
                return process_job
    return None


def evolution_stop(job_id: str) -> dict:
    return _stop_job(job_id, "evolution")


def evolution_results(job_id: str) -> Optional[dict]:
    """Return results from a completed evolution job."""
    job = JobStore.get(job_id)
    if job is None:
        return None
    result_file = job.get("result_file")
    if not result_file or not os.path.exists(result_file):
        return {"job": job, "results": [], "message": "No result file found."}
    with open(result_file, "r", encoding="utf-8") as fh:
        results = json.load(fh)
    return {"job": job, "results": results}


def _running_evolution_auto_run_process_jobs(existing_jobs: List[dict]) -> List[dict]:
    """Expose legacy auto-run processes that predate JobStore tracking."""
    proc_root = Path("/proc")
    if not proc_root.exists():
        return []

    tracked_pids = set()
    for job in existing_jobs:
        if job.get("pid") is None or job.get("status") not in ("pending", "running"):
            continue
        try:
            tracked_pids.add(int(job["pid"]))
        except (TypeError, ValueError):
            continue
    process_jobs: List[dict] = []
    for proc_dir in proc_root.iterdir():
        if not proc_dir.name.isdigit():
            continue
        pid = int(proc_dir.name)
        if pid in tracked_pids:
            continue
        try:
            cwd = os.path.realpath(os.readlink(proc_dir / "cwd"))
            if cwd != SCRIPT_DIR:
                continue
            raw_cmdline = (proc_dir / "cmdline").read_bytes()
        except (FileNotFoundError, PermissionError, ProcessLookupError, OSError):
            continue

        args = [arg.decode("utf-8", errors="replace") for arg in raw_cmdline.split(b"\0") if arg]
        script_indexes = [
            index for index, arg in enumerate(args)
            if os.path.basename(arg) == "brain_cli.py"
        ]
        if not any(args[index + 1:index + 3] == ["evolution", "auto-run"] for index in script_indexes):
            continue

        now = datetime.datetime.now().isoformat()
        process_jobs.append({
            "id": f"proc-{pid}",
            "type": "evolution",
            "status": "running",
            "created_at": "",
            "updated_at": now,
            "params": {
                "mode": "auto-run",
                "source": "process",
                "cmd": args,
            },
            "result_file": None,
            "error": None,
            "pid": pid,
            "progress_message": "Detected running evolution auto-run process not tracked in JobStore.",
        })
    return process_jobs


def evolution_list() -> List[dict]:
    jobs = JobStore.list_jobs("evolution")
    jobs.extend(_running_evolution_auto_run_process_jobs(jobs))
    jobs.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return jobs
