import os
import csv
import io
import json
import time
import random
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from datetime import datetime, timezone, timedelta
from urllib.parse import parse_qs, quote
from typing import Optional, List, Dict, Any

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
import jwt
import uvicorn

# Load .env before importing/bootstrapping db
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(dotenv_path=BASE_DIR / ".env")

from server.db import get_connection, bootstrap_database, hash_password, verify_password
from server.erlang_c import calculate_erlang_c, calculate_token_wait_erlang_c
from server.email_service import (
    is_smtp_configured,
    get_smtp_status,
    save_smtp_config,
    send_registration_otp_email,
    send_user_registration_email,
    send_token_generated_email,
    send_token_called_email,
    send_urgent_grace_recall_email,
    send_turn_approaching_email,
    send_staff_application_received_email,
    send_admin_new_staff_notification_email,
    send_staff_approved_email,
    send_staff_rejected_email,
    send_token_cancelled_email,
    send_admin_test_email,
)
from server.sms_service import (
    normalize_phone,
    mask_phone,
    is_sms_configured,
    get_sms_status,
    save_sms_config,
    send_registration_otp_sms,
    send_registration_confirmed_sms,
    send_token_generated_sms,
    send_token_called_sms,
    send_urgent_grace_recall_sms,
    send_staff_approved_sms,
    send_admin_test_sms,
)
from server.audio_service import build_announcement_wav, play_announcement_on_host_async

# Initialize and seed SQLite database
bootstrap_database()

PORT = int(os.getenv("PORT", "5000") or 5000)
JWT_SECRET = os.getenv("JWT_SECRET") or "quenexx_secure_jwt_secret_2026"
SESSION_COOKIE = "quenexx_session"
DAILY_TOKEN_LIMIT_PER_COUNTER = 2
IST = timezone(timedelta(hours=5, minutes=30))

_monitor_stop_event = threading.Event()
_last_client_activity_ts: float = 0.0
_ACTIVE_DEVICE_WINDOW_SECONDS = 45.0


def _touch_client_activity() -> None:
    global _last_client_activity_ts
    _last_client_activity_ts = time.time()


def _has_active_client_session() -> bool:
    """True only when at least one browser/device has actively used an app route recently."""
    if _last_client_activity_ts <= 0.0:
        return False
    return (time.time() - _last_client_activity_ts) <= _ACTIVE_DEVICE_WINDOW_SECONDS


def _parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def _compute_grace_info(token_dict: Dict[str, Any]) -> Dict[str, Any]:
    total_sec = int(token_dict.get("graceSeconds") or 120)
    threshold_sec = max(1, int((0.10 * total_sec) + 0.999))  # final 10% threshold
    expires_dt = _parse_iso(token_dict.get("graceExpiresAt"))
    if token_dict.get("status") != "called" or not expires_dt:
        return {
            "active": False,
            "totalSeconds": total_sec,
            "thresholdSeconds": threshold_sec,
            "remainingSeconds": 0,
            "isCritical": False,
            "isExpired": False,
            "formattedCountdown": "00:00",
        }

    remaining = max(0, int((expires_dt - datetime.now(timezone.utc)).total_seconds()))
    is_critical = (remaining <= threshold_sec) or bool(token_dict.get("isGraceCritical"))
    called_dt = _parse_iso(token_dict.get("calledAt"))
    since_call = (datetime.now(timezone.utc) - called_dt).total_seconds() if called_dt else 999.0
    is_fresh_call = 0.0 <= since_call <= 2.4
    mins, secs = divmod(remaining, 60)
    return {
        "active": True,
        "totalSeconds": total_sec,
        "thresholdSeconds": threshold_sec,
        "remainingSeconds": remaining,
        "isCritical": is_critical,
        "isExpired": remaining <= 0,
        "isFreshCall": is_fresh_call,
        "formattedCountdown": f"{mins:02d}:{secs:02d}",
    }


def _run_grace_check_once() -> None:
    """Check all 'called' tokens when app is open; at <=10% grace remaining, dispatch urgent recall once."""
    if not _has_active_client_session():
        return

    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat().replace("+00:00", "Z")
    urgent_dispatches = []

    conn = get_connection()
    try:
        called_rows = conn.execute(
            "SELECT * FROM tokens WHERE status = 'called' AND graceExpiresAt IS NOT NULL"
        ).fetchall()

        for row in called_rows:
            tok = dict(row)
            expires_dt = _parse_iso(tok.get("graceExpiresAt"))
            if not expires_dt:
                continue

            total_sec = max(10, int(tok.get("graceSeconds") or 120))
            threshold_sec = max(1.0, 0.10 * total_sec)
            remaining = (expires_dt - now_dt).total_seconds()

            if remaining <= threshold_sec:
                last_recall_dt = _parse_iso(tok.get("lastUrgentRecallAt"))
                # Send urgent email/SMS/voice recall strictly once per call (and ignore stale long-expired tokens)
                should_trigger_once = (last_recall_dt is None) and (remaining > -30.0)

                if should_trigger_once:
                    new_count = int(tok.get("calledCount") or 1) + 1
                    conn.execute(
                        """
                        UPDATE tokens
                        SET isGraceCritical = 1, calledCount = ?, lastUrgentRecallAt = ?, calledAt = ?
                        WHERE id = ?
                        """,
                        (new_count, now_iso, now_iso, tok["id"]),
                    )
                    counter_row = conn.execute("SELECT * FROM counters WHERE id = ?", (tok.get("counterId"),)).fetchone()
                    counter_dict = dict(counter_row) if counter_row else {"name": "Counter Desk", "label": "Active Desk"}
                    urgent_dispatches.append((tok, counter_dict, max(0, int(remaining)), new_count))
                elif not tok.get("isGraceCritical"):
                    conn.execute("UPDATE tokens SET isGraceCritical = 1 WHERE id = ?", (tok["id"],))

        conn.commit()
    except Exception as exc:
        print(f"[QUENEXX GRACE MONITOR ERROR] {exc}")
    finally:
        conn.close()

    for tok, counter_dict, rem_sec, recall_num in urgent_dispatches:
        svc = next((s for s in CAMPUS_SERVICES if s["id"] == tok["serviceId"]), {"name": "Campus Desk"})
        if tok.get("studentEmail"):
            send_urgent_grace_recall_email(
                student_name=tok["studentName"],
                student_email=tok["studentEmail"],
                token_id=tok["id"],
                counter_name=counter_dict.get("name", "Counter Desk"),
                counter_label=counter_dict.get("label") or "",
                department_name=svc["name"],
                remaining_seconds=rem_sec,
                recall_count=recall_num,
            )
        if tok.get("phone"):
            send_urgent_grace_recall_sms(
                student_name=tok["studentName"],
                phone=tok["phone"],
                token_id=tok["id"],
                counter_name=counter_dict.get("name", "Counter Desk"),
                remaining_seconds=rem_sec,
                recall_count=recall_num,
            )
        play_announcement_on_host_async(tok["id"], counter_dict.get("name", "Counter 1"), urgent=True)
        log_audit(
            action="TOKEN_URGENT_RECALL",
            category="Grace Monitor",
            actor_email=tok.get("studentEmail") or "system",
            actor_name="QUENEXX Auto-Recall",
            actor_role="system",
            details=f"Final 10% grace window! Auto-recalled Token {tok['id']} (Recall #{recall_num}, {rem_sec}s left) at {counter_dict.get('name')} & dispatched fast urgent email + SMS.",
            ip="127.0.0.1",
        )


def _grace_monitor_loop() -> None:
    while not _monitor_stop_event.is_set():
        _run_grace_check_once()
        _monitor_stop_event.wait(1.0)


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    _monitor_stop_event.clear()
    t = threading.Thread(target=_grace_monitor_loop, daemon=True)
    t.start()
    yield
    _monitor_stop_event.set()


app = FastAPI(
    title="QUENEXX – Smart Queue Management System",
    version="2.0.0",
    description="100% Python Full-Stack Smart Queue Management System (FastAPI + Jinja2 + SQLite WAL + Erlang-C + smtplib).",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def track_active_device_presence(request: Request, call_next):
    path = request.url.path or "/"
    if path.startswith(("/student", "/staff", "/admin", "/tv", "/kiosk", "/analytics", "/verify-otp", "/api/queue/", "/api/auth/", "/api/staff/", "/api/admin/")) and not path.startswith("/api/queue/reset-demo"):
        _touch_client_activity()
    return await call_next(request)

# Mount static CSS and Jinja2 HTML templates
STATIC_DIR = BASE_DIR / "static"
TEMPLATES_DIR = BASE_DIR / "templates"
for _d in (STATIC_DIR, TEMPLATES_DIR):
    try:
        _d.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

# Campus Services
CAMPUS_SERVICES: List[Dict[str, Any]] = [
    {"id": "ADM", "name": "Admission & Document Verification", "department": "Academic Section", "avgServiceTimeMinutes": 7, "prefix": "A", "color": "#7E004B"},
    {"id": "MED", "name": "Campus Health Center & Clinic", "department": "Medical Services", "avgServiceTimeMinutes": 5, "prefix": "M", "color": "#E11D48"},
    {"id": "ACC", "name": "Accounts & Scholarship Desk", "department": "Finance Section", "avgServiceTimeMinutes": 6, "prefix": "F", "color": "#0284C7"},
    {"id": "LIB", "name": "Central Library Issue & Return", "department": "Library Services", "avgServiceTimeMinutes": 3, "prefix": "L", "color": "#059669"},
    {"id": "CAN", "name": "Student Cafeteria Meal Token", "department": "Hostel & Food Service", "avgServiceTimeMinutes": 2, "prefix": "C", "color": "#D97706"},
    {"id": "IT", "name": "Campus IT & Wi-Fi Helpdesk", "department": "Computer Center", "avgServiceTimeMinutes": 4, "prefix": "T", "color": "#7C3AED"},
]

PITCH_SLIDES = [
    {
        "tag": "Slide 1 • Overview",
        "title": "QUENEXX – Smart Queue Management System",
        "heading": "Eliminating Physical Standing Queues",
        "body": "QUENEXX replaces crowded physical lines at Academic Admissions, Health Clinic, Library, and Accounts desks with virtual tokens, real-time waiting predictions, and automated SMTP alerts.",
        "bullets": ["100% Python Full-Stack", "Anti-Spam Daily Limits", "Multi-Role Governance"],
    },
    {
        "tag": "Slide 2 • Authentication & RBAC",
        "title": "Three-Role Secure Access Control",
        "heading": "Student (Roll Number Verified), Counter Staff, and Administrator",
        "body": "Students register with their Roll Number and bcrypt-hashed passwords. Counter staff applications enter PENDING_APPROVAL state until reviewed and assigned a desk by the Administrator.",
        "bullets": ["Roll Number Verification", "bcrypt Password Hashing", "Pending Approval Workflow"],
    },
    {
        "tag": "Slide 3 • Student Experience & Anti-Spam",
        "title": "Live Virtual Token Card & 2-Token Daily Limit",
        "heading": "Token A-042 • Position Tracking • Max 2 Tokens/Counter/Day",
        "body": "Students generate unique tokens from any device, view their exact queue position, and are restricted to 2 tokens per counter per day to prevent spamming and phishing.",
        "bullets": ["2 Tokens/Counter/Day Cap", "Priority Lane Support", "Live Queue History"],
    },
    {
        "tag": "Slide 4 • Mathematical Model",
        "title": "Erlang-C (M/M/c) Waiting-Time Engine",
        "heading": "Scientific Multi-Server Queueing Theory",
        "body": "QUENEXX computes desk utilization ρ = λ/(cμ), probability of delay P_wait, and expected waiting time W_q = P_wait / (cμ − λ) across active service counters.",
        "bullets": ["ρ = λ / (cμ) < 1", "Erlang-C P_wait", "Dynamic W_q Predictions"],
    },
    {
        "tag": "Slide 5 • Critical Notification Engine",
        "title": "Real SMTP Email Integration (Python smtplib)",
        "heading": "7+ Automated Transactional Email Events",
        "body": "From registration welcome emails to instant 'Your QUENEXX Token Has Been Called!' alerts when staff click Call Next, plus turn-approaching alerts when 2 tokens remain ahead.",
        "bullets": ["HTML Email Templates", "Retry & Deduplication", "SQLite Email Audit Log"],
    },
    {
        "tag": "Slide 6 • Counter & Kiosk Operations",
        "title": "Counter Console & Walk-In Thermal Kiosk",
        "heading": "Inclusive Campus Access for Every Student",
        "body": "Staff operate dedicated Call Next, Recall, Complete, and Skip controls. Walk-in visitors can dispense printable thermal queue slips at the Walk-in Kiosk.",
        "bullets": ["1-Click Call Next + Email", "Walk-in Thermal Slip", "Priority Queue Routing"],
    },
    {
        "tag": "Slide 7 • Overhead Display",
        "title": "Public TV Signage Board",
        "heading": "Real-Time Lobby Synchronization",
        "body": "Campus lobby screens display active tokens across Counter 1 through Counter 4 alongside upcoming tokens and live announcements.",
        "bullets": ["5-Second Auto-Sync", "Multi-Counter Grid", "Upcoming Queue Strip"],
    },
    {
        "tag": "Slide 8 • Architecture & Impact",
        "title": "Production Python Architecture",
        "heading": "FastAPI + SQLite WAL + smtplib + Jinja2",
        "body": "Built for high reliability, security against queue abuse, and seamless digital campus operations.",
        "bullets": ["Pure Python Stack", "SQLite WAL Mode", "Erlang-C Engine"],
    },
]


def _iso_now(offset_minutes: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(minutes=offset_minutes)
    return dt.isoformat().replace("+00:00", "Z")


def _today_ist_start_utc_iso() -> str:
    now_ist = datetime.now(IST)
    midnight_ist = now_ist.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight_ist.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _count_student_tokens_today(
    conn,
    student_email: Optional[str],
    roll_number: Optional[str],
    service_id: str,
) -> int:
    start_iso = _today_ist_start_utc_iso()
    clean_email = (student_email or "").strip().lower()
    clean_roll = (roll_number or "").strip().upper()

    if clean_email and clean_roll:
        row = conn.execute(
            """
            SELECT count(*) as count FROM tokens
            WHERE serviceId = ? AND createdAt >= ?
              AND (LOWER(studentEmail) = ? OR UPPER(rollNumber) = ?)
            """,
            (service_id, start_iso, clean_email, clean_roll),
        ).fetchone()
        return row["count"] if row else 0
    if clean_email:
        row = conn.execute(
            """
            SELECT count(*) as count FROM tokens
            WHERE serviceId = ? AND createdAt >= ? AND LOWER(studentEmail) = ?
            """,
            (service_id, start_iso, clean_email),
        ).fetchone()
        return row["count"] if row else 0
    if clean_roll:
        row = conn.execute(
            """
            SELECT count(*) as count FROM tokens
            WHERE serviceId = ? AND createdAt >= ? AND UPPER(rollNumber) = ?
            """,
            (service_id, start_iso, clean_roll),
        ).fetchone()
        return row["count"] if row else 0
    return 0


def _client_ip(request: Request) -> str:
    return request.client.host if request.client else "127.0.0.1"


def _create_jwt(user_id: str, role: str, email: str) -> str:
    payload = {
        "id": user_id,
        "role": role,
        "email": email,
        "iat": int(time.time()),
        "exp": int(time.time()) + 7 * 24 * 3600,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm="HS256")


def _get_current_user(request: Request) -> Optional[Dict[str, Any]]:
    token = request.cookies.get(SESSION_COOKIE)
    if not token:
        return None
    try:
        decoded = jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
        user_id = decoded.get("id")
        if not user_id:
            return None
        conn = get_connection()
        try:
            row = conn.execute(
                "SELECT id, name, email, phone, rollNumber, role, department, requestedCounter, assignedCounter, status FROM users WHERE id = ?",
                (user_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()
    except Exception:
        return None


async def _parse_form(request: Request) -> Dict[str, str]:
    body_bytes = await request.body()
    parsed = parse_qs(body_bytes.decode("utf-8"), keep_blank_values=True)
    return {k: v[0] if v else "" for k, v in parsed.items()}


def _redirect_with_flash(url: str, success: Optional[str] = None, error: Optional[str] = None, warning: Optional[str] = None) -> RedirectResponse:
    sep = "&" if "?" in url else "?"
    params = []
    if success:
        params.append(f"success={quote(success)}")
    if error:
        params.append(f"error={quote(error)}")
    if warning:
        params.append(f"warning={quote(warning)}")
    target = f"{url}{sep}{'&'.join(params)}" if params else url
    return RedirectResponse(url=target, status_code=303)


def _base_ctx(request: Request, user: Optional[Dict[str, Any]], active_tab: str, **extra: Any) -> Dict[str, Any]:
    conn = get_connection()
    try:
        waiting_count = conn.execute("SELECT count(*) as count FROM tokens WHERE status = 'waiting'").fetchone()["count"]
    finally:
        conn.close()

    allow_browser_autoplay = (os.name != "nt") or (os.getenv("QUENEXX_HOST_AUDIO", "true").lower() == "false")
    ctx = {
        "request": request,
        "user": user,
        "active_tab": active_tab,
        "waiting_count": waiting_count,
        "allow_browser_autoplay": allow_browser_autoplay,
        "smtp_status": get_smtp_status(),
        "sms_status": get_sms_status(),
        "flash_success": request.query_params.get("success"),
        "flash_error": request.query_params.get("error"),
        "flash_warning": request.query_params.get("warning"),
    }
    ctx.update(extra)
    return ctx


def log_audit(
    action: str,
    category: str,
    details: str,
    actor_email: Optional[str] = "system",
    actor_name: Optional[str] = "System",
    actor_role: Optional[str] = "system",
    ip: Optional[str] = "127.0.0.1",
) -> None:
    log_id = f"LOG-{int(time.time() * 1000)}-{random.randint(0, 99)}"
    now = _iso_now()
    conn = get_connection()
    try:
        conn.execute(
            """
            INSERT INTO audit_logs (id, timestamp, action, category, actorEmail, actorName, actorRole, details, ip)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                log_id,
                now,
                action,
                category,
                actor_email or "system",
                actor_name or "System",
                actor_role or "system",
                details,
                ip or "127.0.0.1",
            ),
        )
        conn.commit()
    finally:
        conn.close()


# =============================================================================
# SHARED DOMAIN HELPERS
# =============================================================================

def _generate_token_core(
    service_id: str,
    student_name: str,
    student_email: Optional[str],
    roll_number: Optional[str],
    phone: Optional[str],
    is_priority: bool,
    priority_reason: Optional[str],
    ip: str,
    enforce_daily_limit: bool = True,
) -> Dict[str, Any]:
    service = next((s for s in CAMPUS_SERVICES if s["id"] == service_id), CAMPUS_SERVICES[0])
    clean_email = (student_email or "").strip().lower() or None
    clean_roll = (roll_number or "").strip().upper() or None

    conn = get_connection()
    try:
        # Look up student's verified phone if phone was not explicitly supplied
        resolved_phone = normalize_phone(phone) or (phone or "").strip() or None
        if not resolved_phone and clean_email:
            u_row = conn.execute("SELECT phone FROM users WHERE email = ?", (clean_email,)).fetchone()
            if u_row and u_row["phone"]:
                resolved_phone = u_row["phone"]

        # Enforce 2 tokens/day per student per counter/service to prevent spamming & phishing
        if enforce_daily_limit and (clean_email or clean_roll):
            used_today = _count_student_tokens_today(conn, clean_email, clean_roll, service["id"])
            if used_today >= DAILY_TOKEN_LIMIT_PER_COUNTER:
                return {
                    "error": (
                        f"Daily limit reached ({used_today}/{DAILY_TOKEN_LIMIT_PER_COUNTER}) for {service['name']}. "
                        f"Each student can generate at most {DAILY_TOKEN_LIMIT_PER_COUNTER} tokens per counter per day to prevent spamming."
                    ),
                    "status_code": 429,
                }

        existing_tokens = conn.execute("SELECT id FROM tokens WHERE serviceId = ?", (service["id"],)).fetchall()
        next_num = 42
        if existing_tokens:
            nums = []
            for t in existing_tokens:
                parts = t["id"].split("-")
                try:
                    nums.append(int(parts[1]))
                except (IndexError, ValueError):
                    nums.append(0)
            next_num = max(nums) + 1

        token_id = f"{service['prefix']}-{str(next_num).zfill(3)}"
        now = _iso_now()

        waiting_count = conn.execute(
            "SELECT count(*) as count FROM tokens WHERE serviceId = ? AND status = 'waiting'",
            (service["id"],),
        ).fetchone()["count"]
        position = waiting_count + 1

        active_counters_rows = conn.execute("SELECT * FROM counters WHERE status = 'active'").fetchall()
        active_counters_for_service = sum(
            1 for c in active_counters_rows if service["id"] in json.loads(c["serviceIds"] or "[]")
        ) or 1

        wait_prediction = calculate_token_wait_erlang_c(
            position=position,
            avg_service_time_minutes=service["avgServiceTimeMinutes"],
            active_counters_count=active_counters_for_service,
        )

        conn.execute(
            """
            INSERT INTO tokens (id, studentName, studentEmail, rollNumber, phone, serviceId, counterId, isPriority, priorityReason, status, calledCount, createdAt, calledAt, completedAt, estimatedWaitMinutes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                token_id,
                student_name or "Student Guest",
                clean_email,
                clean_roll,
                resolved_phone,
                service["id"],
                None,
                1 if is_priority else 0,
                priority_reason or None,
                "waiting",
                0,
                now,
                None,
                None,
                wait_prediction["minutes"],
            ),
        )
        conn.commit()
        created_token = dict(conn.execute("SELECT * FROM tokens WHERE id = ?", (token_id,)).fetchone())
    finally:
        conn.close()

    if clean_email:
        send_token_generated_email(
            student_name=student_name or "Student",
            student_email=clean_email,
            token_id=token_id,
            department_name=service["name"],
            counter_label="Allocated upon call",
            position=position,
            wait_minutes=wait_prediction["minutes"],
            created_at=now,
            roll_number=clean_roll,
        )
    if resolved_phone and normalize_phone(resolved_phone):
        send_token_generated_sms(
            student_name=student_name or "Student",
            phone=resolved_phone,
            token_id=token_id,
            department_name=service["name"],
            position=position,
            wait_minutes=wait_prediction["minutes"],
        )

    log_audit(
        action="TOKEN_ISSUED",
        category="Queue Lifecycle",
        actor_email=clean_email or "kiosk@quenexx.local",
        actor_name=student_name or "Walk-in Student",
        actor_role="student",
        details=f"Generated virtual token {token_id} for {service['name']} (Roll: {clean_roll or 'Walk-in'}). Queue Position: #{position}. Erlang-C Est: ≈ {wait_prediction['minutes']} min.",
        ip=ip,
    )

    return {
        "token": created_token,
        "position": position,
        "waitMinutes": wait_prediction["minutes"],
        "erlangBreakdown": wait_prediction["breakdown"],
        "serviceName": service["name"],
    }


def _call_next_core(counter_id: str, staff_name: Optional[str], staff_email: Optional[str], ip: str) -> Dict[str, Any]:
    conn = get_connection()
    try:
        counter = conn.execute("SELECT * FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if not counter:
            return {"error": "Counter not found.", "status_code": 404}

        counter_dict = dict(counter)
        if counter_dict.get("status") == "on_break":
            return {"error": f"{counter_dict['name']} is currently ON BREAK. Click 'Resume from Break' before calling tokens.", "status_code": 400}
        if counter_dict.get("status") != "active":
            return {"error": f"{counter_dict['name']} is currently {counter_dict.get('status')}. Resume counter before calling tokens.", "status_code": 400}

        service_ids = json.loads(counter_dict["serviceIds"] or "[]")

        if counter_dict.get("currentTokenId"):
            now = _iso_now()
            conn.execute(
                """
                UPDATE tokens
                SET status = 'completed', completedAt = ?, isGraceCritical = 0
                WHERE id = ? AND (status = 'serving' OR status = 'called')
                """,
                (now, counter_dict["currentTokenId"]),
            )

        if not service_ids:
            next_token = None
        else:
            placeholders = ",".join("?" for _ in service_ids)
            query = f"""
                SELECT * FROM tokens
                WHERE status = 'waiting' AND serviceId IN ({placeholders})
                ORDER BY isPriority DESC, createdAt ASC
                LIMIT 1
            """
            next_token = conn.execute(query, service_ids).fetchone()

        if not next_token:
            conn.execute("UPDATE counters SET currentTokenId = NULL WHERE id = ?", (counter_id,))
            conn.commit()
            counter_dict["currentTokenId"] = None
            counter_dict["serviceIds"] = service_ids
            return {
                "message": f"No more tokens waiting in queue for {counter_dict['name']}.",
                "token": None,
                "counter": counter_dict,
            }

        next_token_dict = dict(next_token)
        now_dt = datetime.now(timezone.utc)
        call_time = now_dt.isoformat().replace("+00:00", "Z")
        grace_seconds = max(10, int(counter_dict.get("graceTimeSeconds") or 120))
        grace_expires_at = (now_dt + timedelta(seconds=grace_seconds)).isoformat().replace("+00:00", "Z")

        conn.execute(
            """
            UPDATE tokens
            SET status = 'called', counterId = ?, calledAt = ?, calledCount = calledCount + 1,
                graceSeconds = ?, graceExpiresAt = ?, isGraceCritical = 0, lastUrgentRecallAt = NULL
            WHERE id = ?
            """,
            (counter_id, call_time, grace_seconds, grace_expires_at, next_token_dict["id"]),
        )
        conn.execute(
            """
            UPDATE counters
            SET currentTokenId = ?, totalServedToday = totalServedToday + 1
            WHERE id = ?
            """,
            (next_token_dict["id"], counter_id),
        )
        conn.commit()

        upcoming_rows = conn.execute(
            """
            SELECT * FROM tokens
            WHERE status = 'waiting' AND serviceId = ?
            ORDER BY isPriority DESC, createdAt ASC
            LIMIT 3
            """,
            (next_token_dict["serviceId"],),
        ).fetchall()

        updated_token = dict(conn.execute("SELECT * FROM tokens WHERE id = ?", (next_token_dict["id"],)).fetchone())
        updated_counter = dict(conn.execute("SELECT * FROM counters WHERE id = ?", (counter_id,)).fetchone())
        updated_counter["serviceIds"] = json.loads(updated_counter.get("serviceIds") or "[]")
    finally:
        conn.close()

    service = next((s for s in CAMPUS_SERVICES if s["id"] == next_token_dict["serviceId"]), {"name": "Campus Desk", "avgServiceTimeMinutes": 5})

    if next_token_dict.get("studentEmail"):
        send_token_called_email(
            student_name=next_token_dict["studentName"],
            student_email=next_token_dict["studentEmail"],
            token_id=next_token_dict["id"],
            counter_name=counter_dict["name"],
            counter_label=counter_dict.get("label") or "",
            department_name=service["name"],
            timestamp=call_time,
        )
    if next_token_dict.get("phone") and normalize_phone(next_token_dict.get("phone")):
        send_token_called_sms(
            student_name=next_token_dict["studentName"],
            phone=next_token_dict["phone"],
            token_id=next_token_dict["id"],
            counter_name=counter_dict["name"],
            counter_label=counter_dict.get("label") or "",
        )
    play_announcement_on_host_async(next_token_dict["id"], counter_dict.get("name", "Counter 1"), urgent=False)

    if len(upcoming_rows) >= 2:
        second_in_line = dict(upcoming_rows[1])
        if second_in_line.get("studentEmail"):
            send_turn_approaching_email(
                student_name=second_in_line["studentName"],
                student_email=second_in_line["studentEmail"],
                token_id=second_in_line["id"],
                department_name=service["name"],
                tokens_ahead=2,
                est_minutes=int(service["avgServiceTimeMinutes"] * 1.5 + 0.5),
            )

    log_audit(
        action="TOKEN_CALLED",
        category="Counter Operation",
        actor_email=staff_email or "staff@campus.edu",
        actor_name=staff_name or counter_dict.get("staffName") or "Counter Operator",
        actor_role="staff",
        details=f"Called Token {next_token_dict['id']} to {counter_dict['name']} ({counter_dict.get('label')}). Dispatched instant 'Token Called' notification email to {next_token_dict.get('studentEmail') or 'Walk-in'}.",
        ip=ip,
    )

    return {
        "message": f"Token {next_token_dict['id']} called to {counter_dict['name']}! Notification email dispatched.",
        "token": updated_token,
        "counter": updated_counter,
    }


def _reset_demo_core() -> None:
    conn = get_connection()
    try:
        conn.execute("DELETE FROM tokens")
        conn.execute("DELETE FROM email_logs")
        conn.execute("DELETE FROM sms_logs")
        conn.execute("DELETE FROM otp_verifications")
        demo_tokens = [
            ("A-039", "Rohan Sharma", "rohan.demo@campus.edu", "2023CSE011", "+91-98****1021", "ADM", "C1", 0, None, "serving", 1, _iso_now(-15), _iso_now(-4), None, 0),
            ("M-018", "Debarati Ghosh", "debarati.demo@campus.edu", "2023ECE024", "+91-98****4492", "MED", "C2", 0, None, "serving", 1, _iso_now(-12), _iso_now(-2), None, 0),
            ("L-045", "Subhajit Pal", "subhajit.demo@campus.edu", "2023ME018", "+91-98****8811", "LIB", "C3", 0, None, "serving", 1, _iso_now(-10), _iso_now(-1), None, 0),
            ("A-040", "B. Sen (Faculty / Senior)", "bsen.demo@campus.edu", "FAC-004", "+91-98****0034", "ADM", "C4", 1, "Senior Faculty Clearance", "serving", 1, _iso_now(-8), _iso_now(-1), None, 0),
            ("A-041", "Rahul Roy", "rahul.demo@campus.edu", "2023CSE031", "+91-98****3319", "ADM", None, 0, None, "waiting", 0, _iso_now(-6), None, None, 3),
            ("A-042", "Joydeep Roy", "student@campus.edu", "2023CSE042", "+91-98****5520", "ADM", None, 0, None, "waiting", 0, _iso_now(-4), None, None, 6),
            ("M-019", "Ananya Das", "ananya.demo@campus.edu", "2024ECE108", "+91-98****9012", "MED", None, 0, None, "waiting", 0, _iso_now(-3), None, None, 4),
            ("F-012", "Priya Mukherjee", "priya.demo@campus.edu", "2023EE019", "+91-98****6110", "ACC", None, 0, None, "waiting", 0, _iso_now(-2), None, None, 5),
        ]
        conn.executemany(
            """
            INSERT INTO tokens (id, studentName, studentEmail, rollNumber, phone, serviceId, counterId, isPriority, priorityReason, status, calledCount, createdAt, calledAt, completedAt, estimatedWaitMinutes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            demo_tokens,
        )
        conn.execute("UPDATE counters SET currentTokenId = 'A-039' WHERE id = 'C1'")
        conn.execute("UPDATE counters SET currentTokenId = 'M-018' WHERE id = 'C2'")
        conn.execute("UPDATE counters SET currentTokenId = 'L-045' WHERE id = 'C3'")
        conn.execute("UPDATE counters SET currentTokenId = 'A-040' WHERE id = 'C4'")
        conn.commit()
    finally:
        conn.close()


OTP_EXPIRY_MINUTES = 10
OTP_RESEND_COOLDOWN_SECONDS = 30
_sys_rng = random.SystemRandom()


def _issue_registration_otp(
    user_id: str,
    name: str,
    email: str,
    phone: str,
    role: str,
    roll_number: Optional[str] = None,
) -> Dict[str, Any]:
    """Generate a 6-digit OTP, persist in SQLite, and dispatch via Mobile SMS + Email."""
    otp_code = str(_sys_rng.randint(100000, 999999))
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat().replace("+00:00", "Z")
    expires_iso = (now_dt + timedelta(minutes=OTP_EXPIRY_MINUTES)).isoformat().replace("+00:00", "Z")
    otp_id = f"OTP-{int(time.time() * 1000)}-{_sys_rng.randint(100, 999)}"

    conn = get_connection()
    try:
        conn.execute(
            "DELETE FROM otp_verifications WHERE userId = ? AND purpose = 'registration' AND verifiedAt IS NULL",
            (user_id,),
        )
        conn.execute(
            """
            INSERT INTO otp_verifications (id, userId, email, phone, purpose, targetRole, otpCode, attempts, maxAttempts, expiresAt, createdAt, verifiedAt)
            VALUES (?, ?, ?, ?, 'registration', ?, ?, 0, 5, ?, ?, NULL)
            """,
            (otp_id, user_id, email, phone, role, otp_code, expires_iso, now_iso),
        )
        conn.commit()
    finally:
        conn.close()

    sms_res = send_registration_otp_sms(name=name, phone=phone, otp_code=otp_code, expiry_minutes=OTP_EXPIRY_MINUTES)
    email_res = send_registration_otp_email(
        name=name,
        email=email,
        phone=phone,
        otp_code=otp_code,
        role=role,
        roll_number=roll_number,
        expiry_minutes=OTP_EXPIRY_MINUTES,
    )
    sandbox_hint = otp_code if (not sms_res.get("success") and not email_res.get("success")) else None
    print(f"[QUENEXX OTP] Issued {otp_code} for {email} / {phone} (Role: {role})")

    return {
        "otpId": otp_id,
        "maskedPhone": mask_phone(phone),
        "expiresAt": expires_iso,
        "smsSent": bool(sms_res.get("success")),
        "emailSent": bool(email_res.get("success")),
        "emailError": email_res.get("error"),
        "smsError": sms_res.get("error"),
        "sandboxOtpHint": sandbox_hint,
    }


def _verify_registration_otp_core(email: str, otp_code: str, ip: str) -> Dict[str, Any]:
    clean_email = (email or "").lower().strip()
    clean_otp = (otp_code or "").strip()
    if not clean_email or not clean_otp:
        return {"error": "Email and 6-digit OTP are required.", "status_code": 400}

    conn = get_connection()
    try:
        user_row = conn.execute("SELECT * FROM users WHERE email = ?", (clean_email,)).fetchone()
        if not user_row:
            return {"error": "Account not found for this email address.", "status_code": 404}
        user_dict = dict(user_row)

        if user_dict["status"] != "pending_otp":
            return {"error": "This account is already OTP-verified.", "status_code": 400}

        otp_row = conn.execute(
            """
            SELECT * FROM otp_verifications
            WHERE userId = ? AND purpose = 'registration' AND verifiedAt IS NULL
            ORDER BY createdAt DESC LIMIT 1
            """,
            (user_dict["id"],),
        ).fetchone()
        if not otp_row:
            return {"error": "No pending OTP found. Click 'Resend OTP' to receive a new code.", "status_code": 400}

        otp_dict = dict(otp_row)
        expires_dt = _parse_iso(otp_dict["expiresAt"])
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat().replace("+00:00", "Z")

        if expires_dt and now_dt > expires_dt:
            return {"error": "This OTP has expired. Please click 'Resend OTP' for a fresh code.", "status_code": 400}

        if int(otp_dict["attempts"] or 0) >= int(otp_dict["maxAttempts"] or 5):
            return {"error": "Too many incorrect OTP attempts. Please click 'Resend OTP' for a new code.", "status_code": 429}

        if clean_otp != otp_dict["otpCode"]:
            new_attempts = int(otp_dict["attempts"] or 0) + 1
            conn.execute("UPDATE otp_verifications SET attempts = ? WHERE id = ?", (new_attempts, otp_dict["id"]))
            conn.commit()
            remaining_tries = max(0, int(otp_dict["maxAttempts"] or 5) - new_attempts)
            return {"error": f"Invalid OTP code. {remaining_tries} attempt(s) remaining.", "status_code": 400}

        next_status = "active" if user_dict["role"] == "student" else "pending_approval"
        conn.execute("UPDATE otp_verifications SET verifiedAt = ? WHERE id = ?", (now_iso, otp_dict["id"]))
        conn.execute(
            """
            UPDATE users
            SET status = ?, isEmailVerified = 1, isPhoneVerified = 1, updatedAt = ?
            WHERE id = ?
            """,
            (next_status, now_iso, user_dict["id"]),
        )
        conn.commit()
        user_dict["status"] = next_status
        user_dict["isEmailVerified"] = 1
        user_dict["isPhoneVerified"] = 1
    finally:
        conn.close()

    if user_dict["role"] == "student":
        send_user_registration_email(
            name=user_dict["name"],
            email=user_dict["email"],
            roll_number=user_dict.get("rollNumber"),
        )
        if user_dict.get("phone"):
            send_registration_confirmed_sms(
                name=user_dict["name"],
                phone=user_dict["phone"],
                roll_number=user_dict.get("rollNumber"),
                pending_staff=False,
            )
    else:
        send_staff_application_received_email(
            staff_name=user_dict["name"],
            staff_email=user_dict["email"],
            department=user_dict.get("department") or "Campus Section",
            requested_counter=user_dict.get("requestedCounter"),
        )
        send_admin_new_staff_notification_email(
            admin_email=os.getenv("ADMIN_EMAIL") or "admin@ju.com",
            staff_name=user_dict["name"],
            staff_email=user_dict["email"],
            department=user_dict.get("department") or "Campus Section",
            requested_counter=user_dict.get("requestedCounter"),
        )
        if user_dict.get("phone"):
            send_registration_confirmed_sms(
                name=user_dict["name"],
                phone=user_dict["phone"],
                pending_staff=True,
            )

    log_audit(
        action="OTP_VERIFIED",
        category="Registration",
        actor_email=user_dict["email"],
        actor_name=user_dict["name"],
        actor_role=user_dict["role"],
        details=f"Verified 6-digit OTP for mobile {mask_phone(user_dict.get('phone'))} & email. Account status -> {next_status.upper()}.",
        ip=ip,
    )

    return {"success": True, "user": user_dict}


def _resend_registration_otp_core(email: str, ip: str) -> Dict[str, Any]:
    clean_email = (email or "").lower().strip()
    if not clean_email:
        return {"error": "Email address is required.", "status_code": 400}

    conn = get_connection()
    try:
        user_row = conn.execute("SELECT * FROM users WHERE email = ?", (clean_email,)).fetchone()
        if not user_row:
            return {"error": "Account not found for this email.", "status_code": 404}
        user_dict = dict(user_row)
        if user_dict["status"] != "pending_otp":
            return {"error": "Account is already verified.", "status_code": 400}
        if not user_dict.get("phone"):
            return {"error": "No mobile number on file for OTP.", "status_code": 400}

        latest = conn.execute(
            "SELECT createdAt FROM otp_verifications WHERE userId = ? AND purpose = 'registration' ORDER BY createdAt DESC LIMIT 1",
            (user_dict["id"],),
        ).fetchone()
        if latest:
            created_dt = _parse_iso(latest["createdAt"])
            if created_dt:
                elapsed = (datetime.now(timezone.utc) - created_dt).total_seconds()
                if elapsed < OTP_RESEND_COOLDOWN_SECONDS:
                    wait_sec = max(1, int(OTP_RESEND_COOLDOWN_SECONDS - elapsed))
                    return {"error": f"Please wait {wait_sec}s before requesting another OTP.", "status_code": 429}
    finally:
        conn.close()

    dispatch = _issue_registration_otp(
        user_id=user_dict["id"],
        name=user_dict["name"],
        email=user_dict["email"],
        phone=user_dict["phone"],
        role=user_dict["role"],
        roll_number=user_dict.get("rollNumber"),
    )
    log_audit(
        action="OTP_RESENT",
        category="Registration",
        actor_email=user_dict["email"],
        actor_name=user_dict["name"],
        actor_role=user_dict["role"],
        details=f"Re-dispatched 6-digit registration OTP to SMS ({dispatch['maskedPhone']}) & Email.",
        ip=ip,
    )
    return {"success": True, **dispatch}


# =============================================================================
# FULL-STACK PYTHON WEB UI ROUTES (Jinja2 HTML, Zero JavaScript)
# =============================================================================

@app.get("/", response_class=HTMLResponse)
def root_route(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    if user["role"] == "admin":
        return RedirectResponse(url="/admin", status_code=302)
    if user["role"] == "staff":
        return RedirectResponse(url="/staff", status_code=302)
    return RedirectResponse(url="/student", status_code=302)


@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    user = _get_current_user(request)
    tab = request.query_params.get("tab", "login")
    has_flash = bool(
        request.query_params.get("error")
        or request.query_params.get("success")
        or request.query_params.get("warning")
    )
    show_splash = (tab == "login") and not has_flash and (request.query_params.get("skip_intro") != "1")
    return templates.TemplateResponse(
        request,
        "login.html",
        _base_ctx(request, user, "login", tab=tab, show_splash=show_splash, show_public_nav=False),
    )


@app.post("/login")
async def login_submit(request: Request):
    form = await _parse_form(request)
    email = (form.get("email") or "").lower().strip()
    password = form.get("password") or ""

    if not email or not password:
        return _redirect_with_flash("/login", error="Email and password are required.")

    conn = get_connection()
    try:
        user = conn.execute("SELECT * FROM users WHERE email = ?", (email,)).fetchone()
    finally:
        conn.close()

    if not user or not verify_password(password, user["password"]):
        return _redirect_with_flash("/login", error="Invalid email address or password.")

    if user["status"] == "pending_otp":
        return _redirect_with_flash(
            f"/verify-otp?email={quote(user['email'])}",
            warning="Your account registration is pending OTP verification. Enter the 6-digit OTP sent to your mobile number & email.",
        )

    if user["role"] == "staff" and user["status"] == "pending_approval":
        return _redirect_with_flash(
            "/login",
            warning="Your staff account is currently AWAITING ADMINISTRATOR APPROVAL. You will receive an email once approved.",
        )

    if user["status"] in ("rejected", "suspended"):
        return _redirect_with_flash("/login", error=f"Your account is currently {user['status']}.")

    log_audit(
        action="USER_LOGIN",
        category="Authentication",
        actor_email=user["email"],
        actor_name=user["name"],
        actor_role=user["role"],
        details=f"User logged in successfully as {user['role']}.",
        ip=_client_ip(request),
    )

    dest = "/admin" if user["role"] == "admin" else ("/staff" if user["role"] == "staff" else "/student")
    resp = _redirect_with_flash(dest, success=f"Welcome, {user['name']}!")
    jwt_token = _create_jwt(user["id"], user["role"], user["email"])
    resp.set_cookie(key=SESSION_COOKIE, value=jwt_token, httponly=True, samesite="lax", max_age=7 * 24 * 3600)
    return resp


@app.post("/logout")
def logout_submit():
    resp = RedirectResponse(url="/login", status_code=303)
    resp.delete_cookie(SESSION_COOKIE)
    return resp


@app.post("/register/student")
async def register_student_form(request: Request):
    form = await _parse_form(request)
    name = (form.get("name") or "").strip()
    roll_number = (form.get("rollNumber") or "").strip().upper()
    email = (form.get("email") or "").lower().strip()
    raw_phone = (form.get("phone") or "").strip()
    norm_phone = normalize_phone(raw_phone)
    password = form.get("password") or ""
    confirm = form.get("confirmPassword") or ""

    if not name or not roll_number or not email or not raw_phone or not password:
        return _redirect_with_flash("/login?tab=register_student", error="Full Name, Roll Number, Email, Mobile Number, and Password are required.")
    if not norm_phone:
        return _redirect_with_flash("/login?tab=register_student", error="Please enter a valid 10-digit mobile number (e.g. +91-9876543210 or 9876543210).")
    if password != confirm:
        return _redirect_with_flash("/login?tab=register_student", error="Passwords do not match.")
    if len(password) < 6:
        return _redirect_with_flash("/login?tab=register_student", error="Password must be at least 6 characters.")

    conn = get_connection()
    try:
        existing_email = conn.execute("SELECT id, status FROM users WHERE email = ?", (email,)).fetchone()
        if existing_email and existing_email["status"] != "pending_otp":
            return _redirect_with_flash("/login?tab=register_student", error="An account with this email already exists.")
        existing_roll = conn.execute("SELECT id, status, email FROM users WHERE UPPER(rollNumber) = ?", (roll_number,)).fetchone()
        if existing_roll and existing_roll["status"] != "pending_otp":
            return _redirect_with_flash("/login?tab=register_student", error=f"Roll Number {roll_number} is already registered.")
        if existing_roll and existing_email and existing_roll["id"] != existing_email["id"]:
            conn.execute("DELETE FROM users WHERE id = ? AND status = 'pending_otp'", (existing_roll["id"],))

        ms = int(time.time() * 1000)
        now = _iso_now()
        pw_hash = hash_password(password)
        if existing_email and existing_email["status"] == "pending_otp":
            user_id = existing_email["id"]
            conn.execute(
                """
                UPDATE users
                SET name = ?, phone = ?, rollNumber = ?, password = ?, role = 'student', status = 'pending_otp',
                    isEmailVerified = 0, isPhoneVerified = 0, verificationToken = ?, updatedAt = ?
                WHERE id = ?
                """,
                (name, norm_phone, roll_number, pw_hash, f"vtok_{ms}", now, user_id),
            )
        else:
            user_id = f"USR-STU-{ms}"
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (user_id, name, email, norm_phone, roll_number, pw_hash, "student", "Campus Student", None, None, "pending_otp", 0, 0, f"vtok_{ms}", now, now),
            )
        conn.commit()
    finally:
        conn.close()

    otp_info = _issue_registration_otp(user_id=user_id, name=name, email=email, phone=norm_phone, role="student", roll_number=roll_number)
    log_audit(
        action="OTP_ISSUED",
        category="Registration",
        actor_email=email,
        actor_name=name,
        actor_role="student",
        details=f"Initiated student registration (Roll No: {roll_number}). 6-digit OTP dispatched to SMS ({otp_info['maskedPhone']}) & Email.",
        ip=_client_ip(request),
    )

    msg = f"6-digit OTP sent via SMS to {otp_info['maskedPhone']} and Email to {email}."
    if otp_info.get("sandboxOtpHint"):
        return _redirect_with_flash(
            f"/verify-otp?email={quote(email)}&hint={otp_info['sandboxOtpHint']}",
            warning=f"{msg} [Local Standby Mode - No SMS/SMTP keys in .env: Test OTP is {otp_info['sandboxOtpHint']}]",
        )
    return _redirect_with_flash(f"/verify-otp?email={quote(email)}", success=msg)


@app.post("/register/staff")
async def register_staff_form(request: Request):
    form = await _parse_form(request)
    name = (form.get("name") or "").strip()
    email = (form.get("email") or "").lower().strip()
    raw_phone = (form.get("phone") or "").strip()
    norm_phone = normalize_phone(raw_phone)
    department = (form.get("department") or "Academic Section").strip()
    requested_counter = (form.get("requestedCounter") or "C1").strip()
    password = form.get("password") or ""

    if not name or not email or not raw_phone or not password:
        return _redirect_with_flash("/login?tab=register_staff", error="Name, Email, Mobile Number, and Password are required.")
    if not norm_phone:
        return _redirect_with_flash("/login?tab=register_staff", error="Please enter a valid 10-digit mobile number.")
    if len(password) < 6:
        return _redirect_with_flash("/login?tab=register_staff", error="Password must be at least 6 characters.")

    conn = get_connection()
    try:
        existing_email = conn.execute("SELECT id, status FROM users WHERE email = ?", (email,)).fetchone()
        if existing_email and existing_email["status"] != "pending_otp":
            return _redirect_with_flash("/login?tab=register_staff", error="An account with this email already exists.")

        now = _iso_now()
        pw_hash = hash_password(password)
        if existing_email and existing_email["status"] == "pending_otp":
            user_id = existing_email["id"]
            conn.execute(
                """
                UPDATE users
                SET name = ?, phone = ?, password = ?, role = 'staff', department = ?, requestedCounter = ?,
                    status = 'pending_otp', isEmailVerified = 0, isPhoneVerified = 0, updatedAt = ?
                WHERE id = ?
                """,
                (name, norm_phone, pw_hash, department, requested_counter, now, user_id),
            )
        else:
            user_id = f"USR-STF-{int(time.time() * 1000)}"
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (user_id, name, email, norm_phone, None, pw_hash, "staff", department, requested_counter, None, "pending_otp", 0, 0, None, now, now),
            )
        conn.commit()
    finally:
        conn.close()

    otp_info = _issue_registration_otp(user_id=user_id, name=name, email=email, phone=norm_phone, role="staff")
    log_audit(
        action="OTP_ISSUED",
        category="Staff Registration",
        actor_email=email,
        actor_name=name,
        actor_role="staff",
        details=f"Initiated staff registration for {department} ({requested_counter}). OTP sent to SMS ({otp_info['maskedPhone']}) & Email.",
        ip=_client_ip(request),
    )

    msg = f"6-digit OTP sent via SMS to {otp_info['maskedPhone']} and Email to {email}."
    if otp_info.get("sandboxOtpHint"):
        return _redirect_with_flash(
            f"/verify-otp?email={quote(email)}&hint={otp_info['sandboxOtpHint']}",
            warning=f"{msg} [Local Standby Mode - No SMS/SMTP keys in .env: Test OTP is {otp_info['sandboxOtpHint']}]",
        )
    return _redirect_with_flash(f"/verify-otp?email={quote(email)}", success=msg)


@app.get("/verify-otp", response_class=HTMLResponse)
def verify_otp_page(request: Request):
    user = _get_current_user(request)
    email = (request.query_params.get("email") or "").lower().strip()
    sandbox_hint = (request.query_params.get("hint") or "").strip() or None
    pending_user = None
    latest_email_log = None
    latest_sms_log = None
    if email:
        conn = get_connection()
        try:
            row = conn.execute("SELECT id, name, email, phone, rollNumber, role, status FROM users WHERE email = ?", (email,)).fetchone()
            if row:
                pending_user = dict(row)
                e_row = conn.execute(
                    "SELECT status, error, timestamp FROM email_logs WHERE recipientEmail = ? AND type = 'REGISTRATION_OTP' ORDER BY timestamp DESC LIMIT 1",
                    (email,),
                ).fetchone()
                latest_email_log = dict(e_row) if e_row else None
                if pending_user.get("phone"):
                    s_row = conn.execute(
                        "SELECT status, error, timestamp FROM sms_logs WHERE recipientPhone = ? AND type = 'OTP_VERIFICATION' ORDER BY timestamp DESC LIMIT 1",
                        (pending_user["phone"],),
                    ).fetchone()
                    latest_sms_log = dict(s_row) if s_row else None
                if not sandbox_hint and (not is_smtp_configured() and not is_sms_configured()) and pending_user.get("status") == "pending_otp":
                    otp_row = conn.execute(
                        "SELECT otpCode FROM otp_verifications WHERE userId = ? AND purpose = 'registration' AND verifiedAt IS NULL ORDER BY createdAt DESC LIMIT 1",
                        (pending_user["id"],),
                    ).fetchone()
                    if otp_row:
                        sandbox_hint = otp_row["otpCode"]
        finally:
            conn.close()

    return templates.TemplateResponse(
        request,
        "verify_otp.html",
        _base_ctx(
            request,
            user,
            "login",
            show_public_nav=False,
            otp_email=email,
            pending_user=pending_user,
            masked_phone=mask_phone(pending_user.get("phone")) if pending_user else "",
            sandbox_hint=sandbox_hint,
            latest_email_log=latest_email_log,
            latest_sms_log=latest_sms_log,
        ),
    )


@app.post("/verify-otp")
async def verify_otp_submit(request: Request):
    form = await _parse_form(request)
    email = (form.get("email") or "").lower().strip()
    otp_code = (form.get("otp") or "").strip()

    res = _verify_registration_otp_core(email=email, otp_code=otp_code, ip=_client_ip(request))
    if res.get("error"):
        return _redirect_with_flash(f"/verify-otp?email={quote(email)}", error=res["error"])

    verified_user = res["user"]
    if verified_user["role"] == "student":
        resp = _redirect_with_flash(
            "/student",
            success=f"OTP Verified! Welcome to QUENEXX, {verified_user['name']} (Roll No. {verified_user.get('rollNumber')}). Confirmation SMS & Email sent.",
        )
        resp.set_cookie(
            key=SESSION_COOKIE,
            value=_create_jwt(verified_user["id"], "student", verified_user["email"]),
            httponly=True,
            samesite="lax",
            max_age=7 * 24 * 3600,
        )
        return resp

    return _redirect_with_flash(
        "/login",
        success=f"Mobile & Email OTP verified for {verified_user['name']}! Your staff application is now AWAITING ADMINISTRATOR APPROVAL.",
    )


@app.post("/resend-otp")
async def resend_otp_submit(request: Request):
    form = await _parse_form(request)
    email = (form.get("email") or "").lower().strip()
    res = _resend_registration_otp_core(email=email, ip=_client_ip(request))
    if res.get("error"):
        return _redirect_with_flash(f"/verify-otp?email={quote(email)}", error=res["error"])

    msg = f"Fresh 6-digit OTP re-sent via SMS to {res['maskedPhone']} and Email to {email}."
    if res.get("sandboxOtpHint"):
        return _redirect_with_flash(
            f"/verify-otp?email={quote(email)}&hint={res['sandboxOtpHint']}",
            warning=f"{msg} [Local Standby Mode: Test OTP is {res['sandboxOtpHint']}]",
        )
    return _redirect_with_flash(f"/verify-otp?email={quote(email)}", success=msg)


@app.get("/student", response_class=HTMLResponse)
def student_dashboard(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)

    mode = request.query_params.get("mode", "view")
    conn = get_connection()
    try:
        tokens = [dict(r) for r in conn.execute("SELECT * FROM tokens ORDER BY createdAt DESC").fetchall()]
        counters = []
        for c in conn.execute("SELECT * FROM counters").fetchall():
            cd = dict(c)
            cd["serviceIds"] = json.loads(cd["serviceIds"] or "[]")
            counters.append(cd)

        services_with_counts = []
        for svc in CAMPUS_SERVICES:
            w_count = len([t for t in tokens if t["status"] == "waiting" and t["serviceId"] == svc["id"]])
            used_today = _count_student_tokens_today(conn, user["email"], user.get("rollNumber"), svc["id"])
            services_with_counts.append({
                **svc,
                "waitingCount": w_count,
                "usedToday": used_today,
                "remainingToday": max(0, DAILY_TOKEN_LIMIT_PER_COUNTER - used_today),
                "dailyLimit": DAILY_TOKEN_LIMIT_PER_COUNTER,
            })
    finally:
        conn.close()

    user_tokens = [t for t in tokens if (t.get("studentEmail") or "").lower() == user["email"].lower()]
    active_token = next((t for t in user_tokens if t["status"] in ("called", "serving", "waiting")), None)

    active_service = CAMPUS_SERVICES[0]
    assigned_counter = None
    now_serving_id = "None"
    token_pos = {"position": 0, "peopleAhead": 0, "isNear": False}
    erlang_wait = {"minutes": 0, "breakdown": None}

    if active_token:
        active_service = next((s for s in CAMPUS_SERVICES if s["id"] == active_token["serviceId"]), CAMPUS_SERVICES[0])
        if active_token.get("counterId"):
            assigned_counter = next((c for c in counters if c["id"] == active_token["counterId"]), None)

        serving_tok = next(
            (t for t in tokens if t["serviceId"] == active_token["serviceId"] and t["status"] in ("serving", "called")),
            None,
        )
        now_serving_id = serving_tok["id"] if serving_tok else "None"

        waiting_for_service = sorted(
            [t for t in tokens if t["status"] == "waiting" and t["serviceId"] == active_token["serviceId"]],
            key=lambda x: (0 if x["isPriority"] else 1, x["createdAt"]),
        )
        pos = next((idx + 1 for idx, t in enumerate(waiting_for_service) if t["id"] == active_token["id"]), 0)
        token_pos = {"position": pos, "peopleAhead": max(0, pos - 1), "isNear": 0 < pos <= 3}

        active_counters_count = len([c for c in counters if c["status"] == "active" and active_service["id"] in c["serviceIds"]]) or 1
        erlang_wait = calculate_token_wait_erlang_c(
            position=pos if pos > 0 else 0,
            avg_service_time_minutes=active_service["avgServiceTimeMinutes"],
            active_counters_count=active_counters_count,
        )

    grace_info = _compute_grace_info(active_token) if active_token else {"active": False}

    return templates.TemplateResponse(
        request,
        "student.html",
        _base_ctx(
            request,
            user,
            "student",
            mode=mode,
            auto_refresh=3 if grace_info.get("active") else None,
            services=services_with_counts,
            selected_service_id=request.query_params.get("service", "ADM"),
            counters=counters,
            active_token=active_token,
            active_service=active_service,
            assigned_counter=assigned_counter,
            now_serving_id=now_serving_id,
            token_pos=token_pos,
            erlang_wait=erlang_wait,
            grace_info=grace_info,
            token_history=user_tokens[:15],
            daily_limit=DAILY_TOKEN_LIMIT_PER_COUNTER,
        ),
    )


@app.post("/student/generate-token")
async def student_generate_token_form(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    # Bind email and rollNumber strictly to authenticated session to prevent spoofing/phishing
    res = _generate_token_core(
        service_id=form.get("serviceId") or "ADM",
        student_name=user["name"],
        student_email=user["email"],
        roll_number=user.get("rollNumber"),
        phone=(form.get("phone") or user.get("phone") or "").strip(),
        is_priority=form.get("isPriority") == "1",
        priority_reason=form.get("priorityReason") if form.get("isPriority") == "1" else None,
        ip=_client_ip(request),
        enforce_daily_limit=True,
    )
    if res.get("error"):
        return _redirect_with_flash("/student?mode=book", error=res["error"])

    return _redirect_with_flash(
        "/student?mode=view",
        success=f"Token {res['token']['id']} generated! Position #{res['position']}, Est. Wait ≈ {res['waitMinutes']} min.",
    )


@app.post("/student/cancel-token")
async def student_cancel_token_form(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    token_id = form.get("tokenId") or ""
    conn = get_connection()
    try:
        tok = conn.execute("SELECT * FROM tokens WHERE id = ?", (token_id,)).fetchone()
        if not tok:
            return _redirect_with_flash("/student", error="Token not found.")
        tok_dict = dict(tok)
        conn.execute("UPDATE tokens SET status = 'cancelled', completedAt = ? WHERE id = ?", (_iso_now(), token_id))
        conn.commit()
    finally:
        conn.close()

    svc = next((s for s in CAMPUS_SERVICES if s["id"] == tok_dict["serviceId"]), {"name": "Campus Desk"})
    if tok_dict.get("studentEmail"):
        send_token_cancelled_email(tok_dict["studentName"], tok_dict["studentEmail"], token_id, svc["name"])

    return _redirect_with_flash("/student?mode=book", success=f"Token {token_id} cancelled and confirmation email triggered.")


@app.get("/staff", response_class=HTMLResponse)
def staff_dashboard(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    if user["role"] not in ("staff", "admin"):
        return _redirect_with_flash("/student", error="Counter Console is restricted to approved Counter Staff and Administrators.")

    conn = get_connection()
    try:
        tokens = [dict(r) for r in conn.execute("SELECT * FROM tokens ORDER BY isPriority DESC, createdAt ASC").fetchall()]
        counters = []
        for c in conn.execute("SELECT * FROM counters").fetchall():
            cd = dict(c)
            cd["serviceIds"] = json.loads(cd["serviceIds"] or "[]")
            counters.append(cd)
    finally:
        conn.close()

    selected_counter_id = request.query_params.get("counter") or user.get("assignedCounter") or "C1"
    if selected_counter_id == "ALL":
        selected_counter_id = "C1"
    active_counter = next((c for c in counters if c["id"] == selected_counter_id), counters[0])

    waiting_tokens = [
        t for t in tokens if t["status"] == "waiting" and t["serviceId"] in active_counter["serviceIds"]
    ]
    active_token = next(
        (t for t in tokens if t.get("counterId") == active_counter["id"] and t["status"] in ("called", "serving")),
        None,
    )
    history_tokens = [
        t for t in tokens if t.get("counterId") == active_counter["id"] and t["status"] in ("completed", "skipped")
    ][-6:][::-1]

    grace_info = _compute_grace_info(active_token) if active_token else {"active": False}
    cloud_audio = (os.name != "nt") or (os.getenv("QUENEXX_HOST_AUDIO", "true").lower() == "false")
    refresh_sec = (10 if (cloud_audio and grace_info.get("isFreshCall")) else 3) if grace_info.get("active") else None

    return templates.TemplateResponse(
        request,
        "staff.html",
        _base_ctx(
            request,
            user,
            "staff",
            auto_refresh=refresh_sec,
            counters=counters,
            active_counter=active_counter,
            waiting_tokens=waiting_tokens,
            active_token=active_token,
            grace_info=grace_info,
            history_tokens=history_tokens,
            services=CAMPUS_SERVICES,
        ),
    )


@app.post("/staff/call-next")
async def staff_call_next(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    res = _call_next_core(counter_id, user["name"], user["email"], _client_ip(request))
    if res.get("error"):
        return _redirect_with_flash(f"/staff?counter={counter_id}", error=res["error"])
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=res["message"])


@app.post("/staff/recall")
async def staff_recall(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    token_id = form.get("tokenId") or ""
    counter_id = form.get("counterId") or "C1"

    conn = get_connection()
    try:
        tok = conn.execute("SELECT * FROM tokens WHERE id = ?", (token_id,)).fetchone()
        counter = conn.execute("SELECT * FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if tok:
            conn.execute("UPDATE tokens SET calledCount = calledCount + 1, calledAt = ? WHERE id = ?", (_iso_now(), token_id))
            conn.commit()
            tok_dict = dict(tok)
            counter_dict = dict(counter) if counter else {}
        else:
            tok_dict = None
            counter_dict = {}
    finally:
        conn.close()

    if tok_dict:
        svc = next((s for s in CAMPUS_SERVICES if s["id"] == tok_dict["serviceId"]), {"name": "Campus Desk"})
        if tok_dict.get("studentEmail"):
            send_token_called_email(
                tok_dict["studentName"],
                tok_dict["studentEmail"],
                tok_dict["id"],
                counter_dict.get("name", "Counter Desk"),
                counter_dict.get("label", "Active Desk"),
                svc["name"],
                _iso_now(),
            )
        if tok_dict.get("phone") and normalize_phone(tok_dict.get("phone")):
            send_token_called_sms(
                tok_dict["studentName"],
                tok_dict["phone"],
                tok_dict["id"],
                counter_dict.get("name", "Counter Desk"),
                counter_dict.get("label", "Active Desk"),
            )
        play_announcement_on_host_async(
            tok_dict["id"],
            counter_dict.get("name", "Counter 1"),
            urgent=bool(tok_dict.get("isGraceCritical")),
        )

    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Token {token_id} recalled & voice announcement + notification dispatched.")


@app.post("/staff/test-sound")
async def staff_test_sound(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    token_id = (form.get("tokenId") or "A-042").strip() or "A-042"
    counter_name = (form.get("counterName") or f"Counter {counter_id.replace('C', '')}").strip()
    urgent = form.get("urgent") == "1"
    play_announcement_on_host_async(token_id, counter_name, urgent=urgent, force=True)
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Triggered bell + voice announcement for Token {token_id} at {counter_name}.")


@app.post("/staff/complete")
async def staff_complete(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    token_id = form.get("tokenId") or ""
    conn = get_connection()
    try:
        if token_id:
            conn.execute("UPDATE tokens SET status = 'completed', completedAt = ? WHERE id = ?", (_iso_now(), token_id))
        conn.execute("UPDATE counters SET currentTokenId = NULL WHERE id = ?", (counter_id,))
        conn.commit()
    finally:
        conn.close()
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Token {token_id} marked complete.")


@app.post("/staff/skip")
async def staff_skip(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    token_id = form.get("tokenId") or ""
    conn = get_connection()
    try:
        if token_id:
            conn.execute("UPDATE tokens SET status = 'skipped', completedAt = ? WHERE id = ?", (_iso_now(), token_id))
        conn.execute("UPDATE counters SET currentTokenId = NULL WHERE id = ?", (counter_id,))
        conn.commit()
    finally:
        conn.close()
    return _redirect_with_flash(f"/staff?counter={counter_id}", warning=f"Token {token_id} marked as No-Show / Skipped.")


@app.post("/staff/start-serving")
async def staff_start_serving(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    token_id = form.get("tokenId") or ""
    conn = get_connection()
    try:
        if token_id:
            conn.execute(
                "UPDATE tokens SET status = 'serving', isGraceCritical = 0 WHERE id = ?",
                (token_id,),
            )
            conn.commit()
    finally:
        conn.close()
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Token {token_id} arrived and is now being served.")


@app.post("/staff/break")
async def staff_break_toggle(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    conn = get_connection()
    try:
        c = conn.execute("SELECT name, status FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if not c:
            return _redirect_with_flash("/staff", error="Counter not found.")
        next_status = "active" if c["status"] == "on_break" else "on_break"
        conn.execute("UPDATE counters SET status = ? WHERE id = ?", (next_status, counter_id))
        conn.commit()
        c_name = c["name"]
    finally:
        conn.close()

    action = "COUNTER_ON_BREAK" if next_status == "on_break" else "COUNTER_RESUMED"
    log_audit(action, "Counter Operation", f"{c_name} status changed to {next_status.upper()} by {user['name']}.", user["email"], user["name"], user["role"], _client_ip(request))
    msg = f"{c_name} is now ON BREAK." if next_status == "on_break" else f"{c_name} resumed from break and is ACTIVE."
    return _redirect_with_flash(f"/staff?counter={counter_id}", warning=msg if next_status == "on_break" else None, success=msg if next_status == "active" else None)


@app.post("/staff/toggle-counter")
async def staff_toggle_counter(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    conn = get_connection()
    try:
        c = conn.execute("SELECT status FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if c:
            next_status = "paused" if c["status"] == "active" else "active"
            conn.execute("UPDATE counters SET status = ? WHERE id = ?", (next_status, counter_id))
            conn.commit()
    finally:
        conn.close()
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Counter {counter_id} status updated.")


@app.post("/staff/walkin-token")
async def staff_walkin_token(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] not in ("staff", "admin"):
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    res = _generate_token_core(
        service_id=form.get("serviceId") or "ADM",
        student_name=(form.get("studentName") or "Walk-in Student").strip(),
        student_email=(form.get("studentEmail") or "").strip() or None,
        roll_number=(form.get("rollNumber") or "").strip() or None,
        phone=None,
        is_priority=form.get("isPriority") == "1",
        priority_reason="Operator Expedited" if form.get("isPriority") == "1" else None,
        ip=_client_ip(request),
        enforce_daily_limit=True,
    )
    if res.get("error"):
        return _redirect_with_flash(f"/staff?counter={counter_id}", error=res["error"])
    return _redirect_with_flash(f"/staff?counter={counter_id}", success=f"Walk-in Token {res['token']['id']} queued.")


@app.get("/admin", response_class=HTMLResponse)
def admin_dashboard(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    if user["role"] != "admin":
        dest = "/staff" if user["role"] == "staff" else "/student"
        return _redirect_with_flash(dest, error="Head Admin console is restricted to Administrator accounts.")

    tab = request.query_params.get("tab", "staff")
    log_q = (request.query_params.get("q") or "").strip()

    conn = get_connection()
    try:
        users = [
            dict(r)
            for r in conn.execute(
                "SELECT id, name, email, phone, rollNumber, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, createdAt FROM users ORDER BY createdAt DESC"
            ).fetchall()
        ]
        all_staff = [u for u in users if u["role"] == "staff"]
        pending_staff = [u for u in all_staff if u["status"] == "pending_approval"]

        counters = []
        for c in conn.execute("SELECT * FROM counters").fetchall():
            cd = dict(c)
            cd["serviceIds"] = json.loads(cd["serviceIds"] or "[]")
            counters.append(cd)

        tokens = [dict(r) for r in conn.execute("SELECT * FROM tokens").fetchall()]
        email_logs = [dict(r) for r in conn.execute("SELECT * FROM email_logs ORDER BY timestamp DESC LIMIT 100").fetchall()]
        sms_logs = [dict(r) for r in conn.execute("SELECT * FROM sms_logs ORDER BY timestamp DESC LIMIT 100").fetchall()]
        audit_logs = [dict(r) for r in conn.execute("SELECT * FROM audit_logs ORDER BY timestamp DESC LIMIT 200").fetchall()]
    finally:
        conn.close()

    if log_q:
        ql = log_q.lower()
        audit_logs = [
            l for l in audit_logs
            if ql in (l.get("details") or "").lower()
            or ql in (l.get("action") or "").lower()
            or ql in (l.get("actorEmail") or "").lower()
        ]

    erlang_analytics = []
    for svc in CAMPUS_SERVICES:
        ac = len([c for c in counters if c["status"] == "active" and svc["id"] in c["serviceIds"]]) or 1
        wt = [t for t in tokens if t["status"] == "waiting" and t["serviceId"] == svc["id"]]
        mu = 1.0 / svc["avgServiceTimeMinutes"]
        lam = min((ac * mu) * 0.78, max(0.05, len(wt) * 0.08))
        erlang_analytics.append({
            "serviceId": svc["id"],
            "name": svc["name"],
            "department": svc["department"],
            "activeCounters": ac,
            "waitingCount": len(wt),
            "erlang": calculate_erlang_c(lam, mu, ac),
        })

    return templates.TemplateResponse(
        request,
        "admin.html",
        _base_ctx(
            request,
            user,
            "admin",
            tab=tab,
            log_q=log_q,
            users=users,
            all_staff=all_staff,
            pending_staff=pending_staff,
            counters=counters,
            active_counter_count=len([c for c in counters if c["status"] == "active"]),
            email_logs=email_logs,
            sms_logs=sms_logs,
            audit_logs=audit_logs,
            erlang_analytics=erlang_analytics,
        ),
    )


@app.post("/admin/staff/{staff_id}/approve")
async def admin_approve_staff_form(staff_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    conn = get_connection()
    try:
        staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
        if not staff:
            return _redirect_with_flash("/admin?tab=staff", error="Staff member not found.")
        staff_dict = dict(staff)
        counter = form.get("assignedCounter") or staff_dict.get("requestedCounter") or "C1"
        conn.execute("UPDATE users SET status = 'active', assignedCounter = ?, updatedAt = ? WHERE id = ?", (counter, _iso_now(), staff_id))
        conn.execute("UPDATE counters SET staffId = ?, staffName = ? WHERE id = ?", (staff_dict["id"], staff_dict["name"], counter))
        conn.commit()
    finally:
        conn.close()

    send_staff_approved_email(staff_dict["name"], staff_dict["email"], counter, staff_dict.get("department"))
    if staff_dict.get("phone") and normalize_phone(staff_dict.get("phone")):
        send_staff_approved_sms(staff_dict["name"], staff_dict["phone"], counter)
    log_audit("STAFF_APPROVED", "Staff Management", f"Approved {staff_dict['name']} ({staff_dict['email']}) for {counter}.", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=staff", success=f"Approved {staff_dict['name']} for {counter} and dispatched email/SMS.")


@app.post("/admin/staff/{staff_id}/reject")
async def admin_reject_staff_form(staff_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    reason = (form.get("reason") or "").strip() or None
    conn = get_connection()
    try:
        staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
        if not staff:
            return _redirect_with_flash("/admin?tab=staff", error="Staff member not found.")
        staff_dict = dict(staff)
        conn.execute("UPDATE users SET status = 'rejected', updatedAt = ? WHERE id = ?", (_iso_now(), staff_id))
        conn.commit()
    finally:
        conn.close()

    send_staff_rejected_email(staff_dict["name"], staff_dict["email"], staff_dict.get("department"), reason)
    log_audit("STAFF_REJECTED", "Staff Management", f"Rejected {staff_dict['name']} ({staff_dict['email']}).", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=staff", warning=f"Rejected {staff_dict['name']} and dispatched notification email.")


@app.post("/admin/staff/{staff_id}/suspend")
def admin_suspend_staff_form(staff_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    conn = get_connection()
    try:
        conn.execute("UPDATE users SET status = 'suspended', updatedAt = ? WHERE id = ? AND role = 'staff'", (_iso_now(), staff_id))
        conn.commit()
    finally:
        conn.close()
    log_audit("STAFF_SUSPENDED", "Staff Management", f"Suspended staff ID {staff_id}.", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=staff", warning="Staff account suspended.")


@app.post("/admin/staff/{staff_id}/assign-counter")
async def admin_assign_counter_form(staff_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    counter_id = form.get("counterId") or "C1"
    conn = get_connection()
    try:
        staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
        if staff:
            conn.execute("UPDATE users SET assignedCounter = ?, updatedAt = ? WHERE id = ?", (counter_id, _iso_now(), staff_id))
            conn.execute("UPDATE counters SET staffId = ?, staffName = ? WHERE id = ?", (staff["id"], staff["name"], counter_id))
            conn.commit()
    finally:
        conn.close()
    return _redirect_with_flash("/admin?tab=staff", success=f"Reassigned staff to {counter_id}.")


@app.post("/admin/smtp-config")
async def admin_save_smtp_form(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    host = (form.get("smtpHost") or "smtp.gmail.com").strip()
    try:
        port = int(form.get("smtpPort") or 587)
    except ValueError:
        port = 587
    secure = (form.get("smtpSecure") == "true") or (port == 465)
    username = (form.get("smtpUsername") or "").strip()
    password = form.get("smtpPassword") or ""
    from_email = (form.get("smtpFromEmail") or "").strip() or username
    from_name = (form.get("smtpFromName") or "QUENEXX - Smart Queue System").strip()

    if not host or not username:
        return _redirect_with_flash("/admin?tab=smtp", error="SMTP Host and Username/Email are required.")

    save_smtp_config(host, port, secure, username, password, from_email, from_name)
    log_audit("SMTP_CONFIG_UPDATED", "System Configuration", f"Updated live SMTP settings (Host: {host}:{port}, User: {username}).", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=smtp", success=f"SMTP credentials saved & activated immediately ({username} via {host}:{port})!")


@app.post("/admin/sms-config")
async def admin_save_sms_form(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    save_sms_config(
        provider=form.get("smsProvider") or "",
        twilio_sid=form.get("twilioSid") or "",
        twilio_token=form.get("twilioToken") or "",
        twilio_from=form.get("twilioFrom") or "",
        fast2sms_key=form.get("fast2smsKey") or "",
        webhook_url=form.get("webhookUrl") or "",
        webhook_key=form.get("webhookKey") or "",
    )
    log_audit("SMS_CONFIG_UPDATED", "System Configuration", f"Updated live Mobile SMS gateway configuration (Provider: {form.get('smsProvider') or 'auto'}).", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=sms", success="Mobile SMS gateway settings saved & activated immediately!")


@app.post("/admin/test-email")
async def admin_test_email_form(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    target = (form.get("targetEmail") or "").strip()
    result = send_admin_test_email(target)
    if result.get("success"):
        return _redirect_with_flash("/admin?tab=smtp", success=f"Live SMTP test email sent to {target}!")
    if result.get("notConfigured"):
        return _redirect_with_flash("/admin?tab=smtp", warning="SMTP credentials are missing in .env; logged as standby in email_logs.")
    return _redirect_with_flash("/admin?tab=smtp", error=f"SMTP send failed: {result.get('error')}")


@app.post("/admin/test-sms")
async def admin_test_sms_form(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    target = (form.get("targetPhone") or "").strip()
    result = send_admin_test_sms(target)
    if result.get("success"):
        return _redirect_with_flash("/admin?tab=sms", success=f"Live SMS sent to {result.get('recipientPhone', target)}!")
    if result.get("notConfigured"):
        return _redirect_with_flash("/admin?tab=sms", warning="SMS gateway keys (Twilio/Fast2SMS/Webhook) not set in .env; logged in sms_logs standby.")
    return _redirect_with_flash("/admin?tab=sms", error=f"SMS send failed: {result.get('error')}")


@app.post("/admin/counters/{counter_id}/grace")
async def admin_set_counter_grace_form(counter_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    try:
        grace_sec = max(10, min(3600, int(form.get("graceTimeSeconds") or 120)))
    except ValueError:
        return _redirect_with_flash("/admin?tab=counters", error="Please enter a valid number of seconds (10 to 3600).")

    conn = get_connection()
    try:
        conn.execute("UPDATE counters SET graceTimeSeconds = ? WHERE id = ?", (grace_sec, counter_id))
        conn.commit()
    finally:
        conn.close()

    threshold = max(1, int(0.10 * grace_sec + 0.999))
    log_audit("GRACE_TIME_UPDATED", "Counter Configuration", f"Set grace time for {counter_id} to {grace_sec}s (final 10% urgent recall triggers at ≤{threshold}s).", user["email"], user["name"], "admin", _client_ip(request))
    return _redirect_with_flash("/admin?tab=counters", success=f"Updated {counter_id} grace time to {grace_sec}s (10% urgent recall at ≤{threshold}s remaining).")


@app.post("/admin/users/{target_id}/role")
async def admin_change_role_form(target_id: str, request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    form = await _parse_form(request)
    new_role = form.get("role") or "student"
    if new_role in ("student", "staff", "admin"):
        conn = get_connection()
        try:
            conn.execute("UPDATE users SET role = ?, updatedAt = ? WHERE id = ? AND email != 'admin@ju.com'", (new_role, _iso_now(), target_id))
            conn.commit()
        finally:
            conn.close()
    return _redirect_with_flash("/admin?tab=users", success=f"Updated user role to {new_role}.")


@app.post("/admin/reset-demo")
def admin_reset_demo_form(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)
    _reset_demo_core()
    return _redirect_with_flash("/admin", success="Queue reset to initial demo state.")


@app.get("/admin/export-logs.csv")
def export_logs_csv(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    conn = get_connection()
    try:
        rows = [dict(r) for r in conn.execute("SELECT * FROM audit_logs ORDER BY timestamp DESC").fetchall()]
    finally:
        conn.close()

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Timestamp", "Log ID", "Category", "Action", "Actor Name", "Actor Email", "Role", "Details", "IP"])
    for r in rows:
        writer.writerow([r["timestamp"], r["id"], r["category"], r["action"], r["actorName"], r["actorEmail"], r["actorRole"], r["details"], r["ip"]])

    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=quenexx_audit_logs.csv"},
    )


@app.get("/admin/export-logs.json")
def export_logs_json(request: Request):
    user = _get_current_user(request)
    if not user or user["role"] != "admin":
        return RedirectResponse(url="/login", status_code=302)

    conn = get_connection()
    try:
        rows = [dict(r) for r in conn.execute("SELECT * FROM audit_logs ORDER BY timestamp DESC").fetchall()]
    finally:
        conn.close()

    return Response(
        content=json.dumps(rows, indent=2),
        media_type="application/json",
        headers={"Content-Disposition": "attachment; filename=quenexx_audit_logs.json"},
    )


@app.get("/audio/announce.wav")
def audio_announce_wav(token: str = "A-042", counter: str = "Counter 1", urgent: int = 0):
    wav_bytes = build_announcement_wav(token_id=token, counter_name=counter, urgent=bool(urgent))
    return Response(
        content=wav_bytes,
        media_type="audio/wav",
        headers={"Cache-Control": "no-store, max-age=0"},
    )


@app.get("/tv", response_class=HTMLResponse)
def tv_display(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    conn = get_connection()
    try:
        tokens = [dict(r) for r in conn.execute("SELECT * FROM tokens ORDER BY isPriority DESC, createdAt ASC").fetchall()]
        counters = []
        for c in conn.execute("SELECT * FROM counters").fetchall():
            cd = dict(c)
            cd["serviceIds"] = json.loads(cd["serviceIds"] or "[]")
            active_tok = next((t for t in tokens if t["id"] == cd.get("currentTokenId")), None)
            if active_tok:
                active_tok["graceInfo"] = _compute_grace_info(active_tok)
            cd["activeTokenObj"] = active_tok
            counters.append(cd)
    finally:
        conn.close()

    upcoming = [t for t in tokens if t["status"] == "waiting"][:8]
    called_candidates = [
        c for c in counters
        if c.get("activeTokenObj") and c["activeTokenObj"].get("status") == "called"
    ]
    called_candidates.sort(key=lambda c: c["activeTokenObj"].get("calledAt") or "", reverse=True)
    tv_audio_counter = called_candidates[0] if called_candidates else None

    return templates.TemplateResponse(
        request,
        "tv.html",
        _base_ctx(
            request,
            user,
            "tv",
            show_public_nav=False,
            auto_refresh=3,
            counters=counters,
            tv_audio_counter=tv_audio_counter,
            upcoming_tokens=upcoming,
        ),
    )


@app.get("/kiosk", response_class=HTMLResponse)
def kiosk_page(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    slip_id = request.query_params.get("slip")
    conn = get_connection()
    try:
        tokens = [dict(r) for r in conn.execute("SELECT * FROM tokens").fetchall()]
        issued_slip = None
        if slip_id:
            tok = conn.execute("SELECT * FROM tokens WHERE id = ?", (slip_id,)).fetchone()
            if tok:
                td = dict(tok)
                svc = next((s for s in CAMPUS_SERVICES if s["id"] == td["serviceId"]), CAMPUS_SERVICES[0])
                w_pos = len([t for t in tokens if t["status"] == "waiting" and t["serviceId"] == td["serviceId"]])
                issued_slip = {
                    **td,
                    "serviceName": svc["name"],
                    "position": max(1, w_pos),
                    "waitMinutes": td["estimatedWaitMinutes"],
                }
    finally:
        conn.close()

    services_with_counts = [
        {**svc, "waitingCount": len([t for t in tokens if t["status"] == "waiting" and t["serviceId"] == svc["id"]])}
        for svc in CAMPUS_SERVICES
    ]
    return templates.TemplateResponse(
        request,
        "kiosk.html",
        _base_ctx(request, user, "kiosk", show_public_nav=False, services=services_with_counts, issued_slip=issued_slip),
    )


@app.post("/kiosk/issue")
async def kiosk_issue_form(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    form = await _parse_form(request)
    res = _generate_token_core(
        service_id=form.get("serviceId") or "ADM",
        student_name="Walk-in Student Slip",
        student_email=None,
        roll_number=None,
        phone=None,
        is_priority=form.get("isPriority") == "1",
        priority_reason="Kiosk Priority Request" if form.get("isPriority") == "1" else None,
        ip=_client_ip(request),
        enforce_daily_limit=False,
    )
    return _redirect_with_flash(f"/kiosk?slip={res['token']['id']}", success=f"Dispensed Walk-in Token {res['token']['id']}.")


@app.get("/analytics", response_class=HTMLResponse)
def analytics_page(request: Request):
    user = _get_current_user(request)
    if not user:
        return RedirectResponse(url="/login", status_code=302)
    if user["role"] != "admin":
        dest = "/staff" if user["role"] == "staff" else "/student"
        return _redirect_with_flash(dest, error="Erlang-C Model analytics is restricted to Administrator accounts.")
    try:
        sim_arrival = max(1, int(request.query_params.get("arrival", "18")))
    except ValueError:
        sim_arrival = 18
    try:
        sim_service = max(1, int(request.query_params.get("service", "5")))
    except ValueError:
        sim_service = 5
    try:
        sim_counters = max(1, int(request.query_params.get("counters", "2")))
    except ValueError:
        sim_counters = 2

    erlang = calculate_erlang_c(lambda_rate=sim_arrival / 60.0, mu=1.0 / sim_service, c=sim_counters)

    conn = get_connection()
    try:
        completed_count = conn.execute("SELECT count(*) as count FROM tokens WHERE status = 'completed'").fetchone()["count"]
        waiting_count = conn.execute("SELECT count(*) as count FROM tokens WHERE status = 'waiting'").fetchone()["count"]
        active_counter_count = conn.execute("SELECT count(*) as count FROM counters WHERE status = 'active'").fetchone()["count"]
    finally:
        conn.close()

    return templates.TemplateResponse(
        request,
        "analytics.html",
        _base_ctx(
            request,
            user,
            "analytics",
            show_public_nav=True,
            sim_arrival=sim_arrival,
            sim_service=sim_service,
            sim_counters=sim_counters,
            erlang=erlang,
            completed_count=completed_count,
            waiting_count=waiting_count,
            active_counter_count=active_counter_count,
        ),
    )


@app.get("/deck", response_class=HTMLResponse)
def deck_page(request: Request):
    return RedirectResponse(url="/", status_code=302)


# =============================================================================
# JSON API SCHEMAS & ENDPOINTS
# =============================================================================

class TestEmailRequest(BaseModel):
    targetEmail: str
    adminEmail: Optional[str] = None


class TestSmsRequest(BaseModel):
    targetPhone: str
    adminEmail: Optional[str] = None


class VerifyOtpRequest(BaseModel):
    email: str
    otp: str


class ResendOtpRequest(BaseModel):
    email: str


class RegisterStudentRequest(BaseModel):
    name: str
    rollNumber: str
    email: str
    phone: str
    password: str
    confirmPassword: Optional[str] = None


class RegisterStaffRequest(BaseModel):
    name: str
    email: str
    phone: str
    department: str
    requestedCounter: Optional[str] = None
    password: str


class LoginRequest(BaseModel):
    email: str
    password: str


class ApproveStaffRequest(BaseModel):
    assignedCounter: Optional[str] = None


class RejectStaffRequest(BaseModel):
    reason: Optional[str] = None


class AssignCounterRequest(BaseModel):
    counterId: str


class GenerateTokenRequest(BaseModel):
    serviceId: Optional[str] = "ADM"
    studentName: Optional[str] = None
    studentEmail: Optional[str] = None
    rollNumber: Optional[str] = None
    phone: Optional[str] = None
    isPriority: Optional[bool] = False
    priorityReason: Optional[str] = None


class CallNextRequest(BaseModel):
    counterId: str
    staffName: Optional[str] = None
    staffEmail: Optional[str] = None


class RecallRequest(BaseModel):
    tokenId: str


class CounterTokenRequest(BaseModel):
    counterId: Optional[str] = None
    tokenId: Optional[str] = None


class CancelTokenRequest(BaseModel):
    tokenId: str


@app.get("/api/status")
def get_status():
    conn = get_connection()
    try:
        user_count = conn.execute("SELECT count(*) as count FROM users").fetchone()["count"]
        token_count = conn.execute("SELECT count(*) as count FROM tokens").fetchone()["count"]
        waiting_count = conn.execute("SELECT count(*) as count FROM tokens WHERE status = 'waiting'").fetchone()["count"]
        email_count = conn.execute("SELECT count(*) as count FROM email_logs").fetchone()["count"]
        sms_count = conn.execute("SELECT count(*) as count FROM sms_logs").fetchone()["count"]
    finally:
        conn.close()

    return {
        "status": "ONLINE",
        "system": "QUENEXX – SMART QUEUE MANAGEMENT SYSTEM",
        "backend": "Python FastAPI (100% Pure Python)",
        "database": "SQLite (WAL Mode Enabled)",
        "dailyTokenLimitPerCounter": DAILY_TOKEN_LIMIT_PER_COUNTER,
        "smtp": get_smtp_status(),
        "sms": get_sms_status(),
        "metrics": {
            "totalUsers": user_count,
            "totalTokens": token_count,
            "activeWaiting": waiting_count,
            "emailsLogged": email_count,
            "smsLogged": sms_count,
        },
    }


@app.post("/api/admin/test-sms")
def admin_test_sms(payload: TestSmsRequest):
    norm_phone = normalize_phone(payload.targetPhone)
    if not norm_phone:
        return JSONResponse(status_code=400, content={"error": "Valid 10-digit mobile number is required for SMS test."})
    result = send_admin_test_sms(norm_phone)
    status_label = "SENT" if result.get("success") else ("SIMULATED (No Credentials)" if result.get("notConfigured") else "FAILED")
    log_audit(
        action="SMS_TEST_SENT",
        category="System Diagnostics",
        actor_email=payload.adminEmail or "admin@ju.com",
        actor_name="Administrator",
        actor_role="admin",
        details=f"Triggered SMS diagnostic test to {norm_phone}. Result: {status_label}",
    )
    return result


@app.post("/api/admin/test-email")
def admin_test_email(payload: TestEmailRequest):
    if not payload.targetEmail or "@" not in payload.targetEmail:
        return JSONResponse(status_code=400, content={"error": "Valid target email is required for SMTP test."})

    result = send_admin_test_email(payload.targetEmail)
    status_label = "SENT" if result.get("success") else ("SIMULATED (No Credentials)" if result.get("notConfigured") else "FAILED")
    log_audit(
        action="SMTP_TEST_SENT",
        category="System Diagnostics",
        actor_email=payload.adminEmail or "admin@ju.com",
        actor_name="Administrator",
        actor_role="admin",
        details=f"Triggered SMTP diagnostic test to {payload.targetEmail}. Result: {status_label}",
    )
    return result


@app.post("/api/auth/register-student")
def register_student(payload: RegisterStudentRequest, request: Request):
    try:
        clean_roll = (payload.rollNumber or "").strip().upper()
        norm_phone = normalize_phone(payload.phone)
        if not payload.name or not clean_roll or not payload.email or not payload.phone or not payload.password:
            return JSONResponse(status_code=400, content={"error": "Full name, roll number, email, mobile number, and password are required."})
        if not norm_phone:
            return JSONResponse(status_code=400, content={"error": "Valid 10-digit mobile number is required."})
        if payload.confirmPassword and payload.password != payload.confirmPassword:
            return JSONResponse(status_code=400, content={"error": "Passwords do not match."})
        if len(payload.password) < 6:
            return JSONResponse(status_code=400, content={"error": "Password must be at least 6 characters long."})

        clean_email = payload.email.lower().strip()
        conn = get_connection()
        try:
            existing_email = conn.execute("SELECT id, status FROM users WHERE email = ?", (clean_email,)).fetchone()
            if existing_email and existing_email["status"] != "pending_otp":
                return JSONResponse(status_code=400, content={"error": "An account with this email address already exists."})
            existing_roll = conn.execute("SELECT id, status FROM users WHERE UPPER(rollNumber) = ?", (clean_roll,)).fetchone()
            if existing_roll and existing_roll["status"] != "pending_otp":
                return JSONResponse(status_code=400, content={"error": f"Roll Number {clean_roll} is already registered."})
            if existing_roll and existing_email and existing_roll["id"] != existing_email["id"]:
                conn.execute("DELETE FROM users WHERE id = ? AND status = 'pending_otp'", (existing_roll["id"],))

            pw_hash = hash_password(payload.password)
            ms = int(time.time() * 1000)
            now = _iso_now()
            verification_token = f"vtok_{random.randint(100000, 999999)}_{ms}"
            if existing_email and existing_email["status"] == "pending_otp":
                user_id = existing_email["id"]
                conn.execute(
                    """
                    UPDATE users SET name = ?, phone = ?, rollNumber = ?, password = ?, role = 'student', status = 'pending_otp',
                        isEmailVerified = 0, isPhoneVerified = 0, verificationToken = ?, updatedAt = ?
                    WHERE id = ?
                    """,
                    (payload.name.strip(), norm_phone, clean_roll, pw_hash, verification_token, now, user_id),
                )
            else:
                user_id = f"USR-STU-{ms}"
                conn.execute(
                    """
                    INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (user_id, payload.name.strip(), clean_email, norm_phone, clean_roll, pw_hash, "student", "Campus Student", None, None, "pending_otp", 0, 0, verification_token, now, now),
                )
            conn.commit()
        finally:
            conn.close()

        otp_info = _issue_registration_otp(user_id=user_id, name=payload.name.strip(), email=clean_email, phone=norm_phone, role="student", roll_number=clean_roll)
        log_audit("OTP_ISSUED", "Registration", f"Student registration OTP sent (Roll No: {clean_roll}, Mobile: {otp_info['maskedPhone']}).", clean_email, payload.name.strip(), "student", _client_ip(request))

        return JSONResponse(
            status_code=201,
            content={
                "message": f"6-digit OTP sent to {otp_info['maskedPhone']} (SMS) and {clean_email} (Email). Verify OTP to activate your account.",
                "requiresOtp": True,
                "email": clean_email,
                "maskedPhone": otp_info["maskedPhone"],
                "expiresAt": otp_info["expiresAt"],
                "sandboxOtpHint": otp_info.get("sandboxOtpHint"),
            },
        )
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Registration failed: {exc}"})


@app.post("/api/auth/register-staff")
def register_staff(payload: RegisterStaffRequest, request: Request):
    try:
        norm_phone = normalize_phone(payload.phone)
        if not payload.name or not payload.email or not payload.phone or not payload.department or not payload.password:
            return JSONResponse(status_code=400, content={"error": "Name, official email, mobile number, department, and password are required."})
        if not norm_phone:
            return JSONResponse(status_code=400, content={"error": "Valid 10-digit mobile number is required."})

        clean_email = payload.email.lower().strip()
        conn = get_connection()
        try:
            existing_email = conn.execute("SELECT id, status FROM users WHERE email = ?", (clean_email,)).fetchone()
            if existing_email and existing_email["status"] != "pending_otp":
                return JSONResponse(status_code=400, content={"error": "An account with this email address already exists."})

            now = _iso_now()
            pw_hash = hash_password(payload.password)
            if existing_email and existing_email["status"] == "pending_otp":
                user_id = existing_email["id"]
                conn.execute(
                    """
                    UPDATE users SET name = ?, phone = ?, password = ?, role = 'staff', department = ?, requestedCounter = ?,
                        status = 'pending_otp', isEmailVerified = 0, isPhoneVerified = 0, updatedAt = ?
                    WHERE id = ?
                    """,
                    (payload.name.strip(), norm_phone, pw_hash, payload.department, payload.requestedCounter or "Pending Assignment", now, user_id),
                )
            else:
                user_id = f"USR-STF-{int(time.time() * 1000)}"
                conn.execute(
                    """
                    INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (user_id, payload.name.strip(), clean_email, norm_phone, None, pw_hash, "staff", payload.department, payload.requestedCounter or "Pending Assignment", None, "pending_otp", 0, 0, None, now, now),
                )
            conn.commit()
        finally:
            conn.close()

        otp_info = _issue_registration_otp(user_id=user_id, name=payload.name.strip(), email=clean_email, phone=norm_phone, role="staff")
        log_audit("OTP_ISSUED", "Staff Registration", f"Staff registration OTP sent ({payload.department}, {otp_info['maskedPhone']}).", clean_email, payload.name.strip(), "staff", _client_ip(request))

        return JSONResponse(
            status_code=201,
            content={
                "message": f"6-digit OTP sent to {otp_info['maskedPhone']} (SMS) and {clean_email} (Email). Verify OTP before Administrator review.",
                "requiresOtp": True,
                "status": "pending_otp",
                "email": clean_email,
                "maskedPhone": otp_info["maskedPhone"],
                "sandboxOtpHint": otp_info.get("sandboxOtpHint"),
            },
        )
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Staff registration failed: {exc}"})


@app.post("/api/auth/verify-otp")
def api_verify_otp(payload: VerifyOtpRequest, request: Request):
    res = _verify_registration_otp_core(payload.email, payload.otp, _client_ip(request))
    if res.get("error"):
        return JSONResponse(status_code=res.get("status_code", 400), content={"error": res["error"]})
    u = res["user"]
    user_obj = {
        "id": u["id"],
        "name": u["name"],
        "email": u["email"],
        "phone": u["phone"],
        "rollNumber": u.get("rollNumber"),
        "role": u["role"],
        "department": u.get("department"),
        "status": u["status"],
        "isPhoneVerified": 1,
        "isEmailVerified": 1,
    }
    resp_body: Dict[str, Any] = {
        "message": "OTP verified successfully!" + (" Account is active." if u["role"] == "student" else " Staff application is awaiting Administrator approval."),
        "user": user_obj,
    }
    if u["role"] == "student":
        resp_body["token"] = _create_jwt(u["id"], u["role"], u["email"])
    return resp_body


@app.post("/api/auth/resend-otp")
def api_resend_otp(payload: ResendOtpRequest, request: Request):
    res = _resend_registration_otp_core(payload.email, _client_ip(request))
    if res.get("error"):
        return JSONResponse(status_code=res.get("status_code", 400), content={"error": res["error"]})
    return {
        "message": f"OTP re-sent to {res['maskedPhone']} (SMS) and Email.",
        "maskedPhone": res["maskedPhone"],
        "expiresAt": res["expiresAt"],
        "sandboxOtpHint": res.get("sandboxOtpHint"),
    }


@app.post("/api/auth/login")
def login(payload: LoginRequest, request: Request):
    try:
        if not payload.email or not payload.password:
            return JSONResponse(status_code=400, content={"error": "Email and password are required."})

        clean_email = payload.email.lower().strip()
        conn = get_connection()
        try:
            user = conn.execute("SELECT * FROM users WHERE email = ?", (clean_email,)).fetchone()
        finally:
            conn.close()

        if not user or not verify_password(payload.password, user["password"]):
            return JSONResponse(status_code=401, content={"error": "Invalid email address or password."})

        if user["status"] == "pending_otp":
            return JSONResponse(status_code=403, content={"error": "OTP verification pending. Verify your 6-digit SMS/Email OTP first.", "status": "pending_otp", "requiresOtp": True, "email": user["email"]})
        if user["role"] == "staff" and user["status"] == "pending_approval":
            return JSONResponse(status_code=403, content={"error": "Your staff account is currently AWAITING ADMINISTRATOR APPROVAL. You will receive an email as soon as your access is approved.", "status": "pending_approval"})
        if user["status"] == "rejected":
            return JSONResponse(status_code=403, content={"error": "Your account application was declined by the administrator.", "status": "rejected"})
        if user["status"] == "suspended":
            return JSONResponse(status_code=403, content={"error": "Your account has been temporarily suspended by campus administration.", "status": "suspended"})

        user_obj = {"id": user["id"], "name": user["name"], "email": user["email"], "phone": user["phone"], "rollNumber": user["rollNumber"], "role": user["role"], "department": user["department"], "assignedCounter": user["assignedCounter"], "requestedCounter": user["requestedCounter"], "status": user["status"]}
        log_audit("USER_LOGIN", "Authentication", f"User logged in successfully as {user['role']}.", user["email"], user["name"], user["role"], _client_ip(request))
        return {"message": "Login successful.", "user": user_obj, "token": _create_jwt(user["id"], user["role"], user["email"])}
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Login failed: {exc}"})


@app.get("/api/admin/staff")
def get_all_staff():
    conn = get_connection()
    try:
        rows = conn.execute(
            """
            SELECT id, name, email, phone, role, department, requestedCounter, assignedCounter, status, isEmailVerified, createdAt, updatedAt
            FROM users WHERE role = 'staff'
            ORDER BY CASE WHEN status = 'pending_approval' THEN 0 ELSE 1 END, createdAt DESC
            """
        ).fetchall()
        return {"staff": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.post("/api/admin/staff/{staff_id}/approve")
def approve_staff(staff_id: str, payload: ApproveStaffRequest, request: Request):
    try:
        conn = get_connection()
        try:
            staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
            if not staff:
                return JSONResponse(status_code=404, content={"error": "Staff member not found."})
            counter = payload.assignedCounter or staff["requestedCounter"] or "C1"
            conn.execute("UPDATE users SET status = 'active', assignedCounter = ?, updatedAt = ? WHERE id = ?", (counter, _iso_now(), staff_id))
            conn.execute("UPDATE counters SET staffId = ?, staffName = ? WHERE id = ?", (staff["id"], staff["name"], counter))
            conn.commit()
            staff_dict = dict(staff)
        finally:
            conn.close()

        send_staff_approved_email(staff_dict["name"], staff_dict["email"], counter, staff_dict["department"])
        if staff_dict.get("phone") and normalize_phone(staff_dict.get("phone")):
            send_staff_approved_sms(staff_dict["name"], staff_dict["phone"], counter)
        log_audit("STAFF_APPROVED", "Staff Management", f"Approved staff member {staff_dict['name']} ({staff_dict['email']}) and assigned to {counter}.", "admin@ju.com", "Administrator", "admin", _client_ip(request))
        staff_dict["status"] = "active"
        staff_dict["assignedCounter"] = counter
        staff_dict.pop("password", None)
        return {"message": f"Staff member {staff_dict['name']} approved successfully for {counter}.", "staff": staff_dict}
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Approval failed: {exc}"})


@app.post("/api/admin/staff/{staff_id}/reject")
def reject_staff(staff_id: str, payload: RejectStaffRequest, request: Request):
    try:
        conn = get_connection()
        try:
            staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
            if not staff:
                return JSONResponse(status_code=404, content={"error": "Staff member not found."})
            conn.execute("UPDATE users SET status = 'rejected', updatedAt = ? WHERE id = ?", (_iso_now(), staff_id))
            conn.commit()
            staff_dict = dict(staff)
        finally:
            conn.close()

        send_staff_rejected_email(staff_dict["name"], staff_dict["email"], staff_dict["department"], payload.reason)
        log_audit("STAFF_REJECTED", "Staff Management", f"Rejected staff application from {staff_dict['name']} ({staff_dict['email']}).", "admin@ju.com", "Administrator", "admin", _client_ip(request))
        staff_dict["status"] = "rejected"
        staff_dict.pop("password", None)
        return {"message": f"Staff application for {staff_dict['name']} has been rejected. Notification email sent.", "staff": staff_dict}
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Rejection failed: {exc}"})


@app.post("/api/admin/staff/{staff_id}/assign-counter")
def assign_counter(staff_id: str, payload: AssignCounterRequest, request: Request):
    try:
        conn = get_connection()
        try:
            staff = conn.execute("SELECT * FROM users WHERE id = ? AND role = 'staff'", (staff_id,)).fetchone()
            if not staff:
                return JSONResponse(status_code=404, content={"error": "Staff member not found."})
            conn.execute("UPDATE users SET assignedCounter = ?, updatedAt = ? WHERE id = ?", (payload.counterId, _iso_now(), staff_id))
            conn.execute("UPDATE counters SET staffId = ?, staffName = ? WHERE id = ?", (staff["id"], staff["name"], payload.counterId))
            conn.commit()
            staff_name = staff["name"]
        finally:
            conn.close()
        log_audit("COUNTER_REASSIGNED", "Staff Management", f"Reassigned staff {staff_name} to desk {payload.counterId}.", "admin@ju.com", "Administrator", "admin", _client_ip(request))
        return {"message": f"Assigned {staff_name} to {payload.counterId} successfully."}
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Counter assignment failed: {exc}"})


@app.get("/api/queue/state")
def get_queue_state():
    conn = get_connection()
    try:
        token_rows = conn.execute(
            """
            SELECT * FROM tokens
            ORDER BY CASE WHEN status = 'serving' THEN 1 WHEN status = 'called' THEN 2 WHEN status = 'waiting' THEN 3 ELSE 4 END,
            isPriority DESC, createdAt ASC
            """
        ).fetchall()
        tokens = [{**dict(t), "graceInfo": _compute_grace_info(dict(t))} for t in token_rows]
        counters = []
        for c in conn.execute("SELECT * FROM counters").fetchall():
            cd = dict(c)
            cd["serviceIds"] = json.loads(cd.get("serviceIds") or "[]")
            counters.append(cd)
    finally:
        conn.close()

    erlang_analytics = []
    for svc in CAMPUS_SERVICES:
        ac = len([c for c in counters if c["status"] == "active" and svc["id"] in c["serviceIds"]]) or 1
        wt = [t for t in tokens if t["status"] == "waiting" and t["serviceId"] == svc["id"]]
        mu = 1.0 / svc["avgServiceTimeMinutes"]
        lam = min((ac * mu) * 0.78, max(0.05, len(wt) * 0.08))
        erlang_analytics.append({"serviceId": svc["id"], "name": svc["name"], "department": svc["department"], "activeCounters": ac, "waitingCount": len(wt), "erlang": calculate_erlang_c(lam, mu, ac)})

    return {"tokens": tokens, "counters": counters, "erlangAnalytics": erlang_analytics, "lastUpdated": _iso_now()}


@app.post("/api/queue/generate")
def generate_token(payload: GenerateTokenRequest, request: Request):
    try:
        res = _generate_token_core(
            service_id=payload.serviceId or "ADM",
            student_name=payload.studentName or "Student Guest",
            student_email=payload.studentEmail,
            roll_number=payload.rollNumber,
            phone=payload.phone,
            is_priority=bool(payload.isPriority),
            priority_reason=payload.priorityReason,
            ip=_client_ip(request),
            enforce_daily_limit=True,
        )
        if res.get("error"):
            return JSONResponse(status_code=res.get("status_code", 429), content={"error": res["error"]})
        return JSONResponse(
            status_code=201,
            content={
                "message": f"Token {res['token']['id']} generated successfully!",
                "token": res["token"],
                "position": res["position"],
                "waitMinutes": res["waitMinutes"],
                "erlangBreakdown": res["erlangBreakdown"],
            },
        )
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Failed to generate token: {exc}"})


@app.post("/api/queue/call-next")
def call_next(payload: CallNextRequest, request: Request):
    try:
        res = _call_next_core(payload.counterId, payload.staffName, payload.staffEmail, _client_ip(request))
        if res.get("error"):
            return JSONResponse(status_code=res.get("status_code", 404), content={"error": res["error"]})
        return res
    except Exception as exc:
        return JSONResponse(status_code=500, content={"error": f"Failed to call token: {exc}"})


@app.post("/api/queue/recall")
def recall_token(payload: RecallRequest):
    conn = get_connection()
    try:
        token = conn.execute("SELECT * FROM tokens WHERE id = ?", (payload.tokenId,)).fetchone()
        if not token:
            return JSONResponse(status_code=404, content={"error": "Token not found."})
        token_dict = dict(token)
        now = _iso_now()
        conn.execute("UPDATE tokens SET calledCount = calledCount + 1, calledAt = ? WHERE id = ?", (now, payload.tokenId))
        conn.commit()
        counter = dict(conn.execute("SELECT * FROM counters WHERE id = ?", (token_dict["counterId"],)).fetchone() or {}) if token_dict.get("counterId") else None
    finally:
        conn.close()

    service = next((s for s in CAMPUS_SERVICES if s["id"] == token_dict["serviceId"]), {"name": "Campus Desk"})
    if token_dict.get("studentEmail"):
        send_token_called_email(token_dict["studentName"], token_dict["studentEmail"], token_dict["id"], counter["name"] if counter else "Counter Desk", (counter.get("label") or "Active Desk") if counter else "Active Desk", service["name"], now)
    if token_dict.get("phone") and normalize_phone(token_dict.get("phone")):
        send_token_called_sms(token_dict["studentName"], token_dict["phone"], token_dict["id"], counter["name"] if counter else "Counter Desk", (counter.get("label") or "Active Desk") if counter else "Active Desk")
    play_announcement_on_host_async(
        token_dict["id"],
        counter["name"] if counter else "Counter 1",
        urgent=bool(token_dict.get("isGraceCritical")),
    )
    return {"message": f"Token {payload.tokenId} recalled successfully."}


class GraceConfigRequest(BaseModel):
    graceTimeSeconds: int


@app.post("/api/admin/counters/{counter_id}/grace")
def api_set_counter_grace(counter_id: str, payload: GraceConfigRequest):
    grace_sec = max(10, min(3600, int(payload.graceTimeSeconds)))
    conn = get_connection()
    try:
        c = conn.execute("SELECT id FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if not c:
            return JSONResponse(status_code=404, content={"error": "Counter not found."})
        conn.execute("UPDATE counters SET graceTimeSeconds = ? WHERE id = ?", (grace_sec, counter_id))
        conn.commit()
    finally:
        conn.close()
    return {"message": f"Grace time for {counter_id} set to {grace_sec}s.", "graceTimeSeconds": grace_sec}


@app.post("/api/staff/break")
def api_toggle_break(payload: CounterTokenRequest):
    counter_id = payload.counterId or "C1"
    conn = get_connection()
    try:
        c = conn.execute("SELECT id, name, status FROM counters WHERE id = ?", (counter_id,)).fetchone()
        if not c:
            return JSONResponse(status_code=404, content={"error": "Counter not found."})
        next_status = "active" if c["status"] == "on_break" else "on_break"
        conn.execute("UPDATE counters SET status = ? WHERE id = ?", (next_status, counter_id))
        conn.commit()
    finally:
        conn.close()
    return {"message": f"{c['name']} is now {next_status}.", "status": next_status}


@app.post("/api/queue/start-serving")
def api_start_serving(payload: CounterTokenRequest):
    conn = get_connection()
    try:
        if payload.tokenId:
            conn.execute("UPDATE tokens SET status = 'serving', isGraceCritical = 0 WHERE id = ?", (payload.tokenId,))
            conn.commit()
    finally:
        conn.close()
    return {"message": "Token status updated to serving."}


@app.post("/api/queue/complete")
def complete_token(payload: CounterTokenRequest):
    now = _iso_now()
    conn = get_connection()
    try:
        if payload.tokenId:
            conn.execute("UPDATE tokens SET status = 'completed', completedAt = ? WHERE id = ?", (now, payload.tokenId))
        if payload.counterId:
            conn.execute("UPDATE counters SET currentTokenId = NULL WHERE id = ?", (payload.counterId,))
        conn.commit()
    finally:
        conn.close()
    return {"message": "Service marked as completed."}


@app.post("/api/queue/skip")
def skip_token(payload: CounterTokenRequest):
    now = _iso_now()
    conn = get_connection()
    try:
        if payload.tokenId:
            conn.execute("UPDATE tokens SET status = 'skipped', completedAt = ? WHERE id = ?", (now, payload.tokenId))
        if payload.counterId:
            conn.execute("UPDATE counters SET currentTokenId = NULL WHERE id = ?", (payload.counterId,))
        conn.commit()
    finally:
        conn.close()
    return {"message": "Token marked as skipped/no-show."}


@app.post("/api/queue/cancel")
def cancel_token(payload: CancelTokenRequest):
    conn = get_connection()
    try:
        token = conn.execute("SELECT * FROM tokens WHERE id = ?", (payload.tokenId,)).fetchone()
        if not token:
            return JSONResponse(status_code=404, content={"error": "Token not found."})
        token_dict = dict(token)
        conn.execute("UPDATE tokens SET status = 'cancelled', completedAt = ? WHERE id = ?", (_iso_now(), payload.tokenId))
        conn.commit()
    finally:
        conn.close()

    service = next((s for s in CAMPUS_SERVICES if s["id"] == token_dict["serviceId"]), {"name": "Campus Desk"})
    if token_dict.get("studentEmail"):
        send_token_cancelled_email(token_dict["studentName"], token_dict["studentEmail"], token_dict["id"], service["name"])
    return {"message": f"Token {payload.tokenId} cancelled successfully."}


@app.post("/api/queue/reset-demo")
def reset_demo():
    _reset_demo_core()
    return {"message": "Queue reset to initial demo state."}


@app.get("/api/logs/email")
def get_email_logs():
    conn = get_connection()
    try:
        rows = conn.execute("SELECT * FROM email_logs ORDER BY timestamp DESC LIMIT 100").fetchall()
        return {"emailLogs": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/api/logs/sms")
def get_sms_logs():
    conn = get_connection()
    try:
        rows = conn.execute("SELECT * FROM sms_logs ORDER BY timestamp DESC LIMIT 100").fetchall()
        return {"smsLogs": [dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/api/logs/audit")
def get_audit_logs():
    conn = get_connection()
    try:
        rows = conn.execute("SELECT * FROM audit_logs ORDER BY timestamp DESC LIMIT 200").fetchall()
        return {"auditLogs": [dict(r) for r in rows]}
    finally:
        conn.close()


def run_server() -> None:
    print("================================================================")
    print(f"🚀 QUENEXX Pure Python Full-Stack Server running on http://localhost:{PORT}")
    print("📚 Database: SQLite WAL mode at data/quenexx.db")
    print(
        "📧 SMTP Status:",
        "CONFIGURED (Real Email Dispatch Ready)"
        if is_smtp_configured()
        else "UNCONFIGURED (Check .env to enable real email delivery)",
    )
    print(
        "📱 SMS Status:",
        f"CONFIGURED ({get_sms_status()['provider']} Ready)"
        if is_sms_configured()
        else "STANDBY (Set Twilio / Fast2SMS / Webhook keys in .env for real carrier SMS)",
    )
    print("📐 Queue Model: Erlang-C M/M/c Multi-server Waiting Time Engine")
    print(f"🛡️ Anti-Spam Policy: Max {DAILY_TOKEN_LIMIT_PER_COUNTER} tokens/day per student per counter")
    print("================================================================")
    uvicorn.run("server.main:app", host="0.0.0.0", port=PORT, reload=False)


if __name__ == "__main__":
    run_server()
