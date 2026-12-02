import os
import ssl
import time
import random
import smtplib
import threading
from datetime import datetime, timezone, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.utils import formataddr
from pathlib import Path
from typing import Optional, Dict, Any

from dotenv import dotenv_values
from server.db import get_connection

BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"

# Deduplication cache: key -> epoch seconds
_deduplication_cache: Dict[str, float] = {}

IST = timezone(timedelta(hours=5, minutes=30))


def _load_settings_map(keys) -> Dict[str, str]:
    out: Dict[str, str] = {}
    try:
        conn = get_connection()
        try:
            placeholders = ",".join("?" for _ in keys)
            rows = conn.execute(
                f"SELECT key, value FROM settings WHERE key IN ({placeholders})",
                tuple(keys),
            ).fetchall()
            for r in rows:
                out[r["key"]] = r["value"]
        finally:
            conn.close()
    except Exception:
        pass
    return out


def _upsert_env_vars(updates: Dict[str, str]) -> None:
    """Persist updated configuration keys into .env cleanly without losing existing entries."""
    lines = ENV_PATH.read_text(encoding="utf-8").splitlines() if ENV_PATH.exists() else []
    seen = set()
    new_lines = []
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            new_lines.append(line)
            continue
        k = line.split("=", 1)[0].strip()
        if k in updates:
            val = updates[k]
            formatted = f'"{val}"' if (" " in val and not val.startswith('"')) else val
            new_lines.append(f"{k}={formatted}")
            seen.add(k)
        else:
            new_lines.append(line)

    for k, val in updates.items():
        if k not in seen:
            formatted = f'"{val}"' if (" " in val and not val.startswith('"')) else val
            new_lines.append(f"{k}={formatted}")

    try:
        ENV_PATH.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    except OSError:
        # Read-only serverless filesystems (e.g. Vercel) persist config in SQLite settings + os.environ
        pass
    for k, val in updates.items():
        os.environ[k] = val


def get_smtp_config() -> Dict[str, Any]:
    keys = ("SMTP_HOST", "SMTP_PORT", "SMTP_SECURE", "SMTP_USERNAME", "SMTP_PASSWORD", "SMTP_FROM_EMAIL", "SMTP_FROM_NAME")
    db_vals = _load_settings_map(keys)
    env_vals = dotenv_values(ENV_PATH) if ENV_PATH.exists() else {}

    def _pick(k: str, default: str = "") -> str:
        val = db_vals.get(k) if k in db_vals else None
        if val is None or val == "":
            if k in env_vals:
                val = env_vals.get(k)
            else:
                val = os.getenv(k)
        return (val or default).strip()

    host = _pick("SMTP_HOST", "smtp.gmail.com")
    port_str = _pick("SMTP_PORT", "587")
    try:
        port = int(port_str)
    except ValueError:
        port = 587
    secure = _pick("SMTP_SECURE", "false").lower() == "true" or port == 465
    username = _pick("SMTP_USERNAME", "")
    password = _pick("SMTP_PASSWORD", "")
    if "gmail" in host.lower() or len(password.replace(" ", "")) == 16:
        password = password.replace(" ", "")
    from_email = _pick("SMTP_FROM_EMAIL", "") or username or "noreply@quenexx.campus.edu"
    from_name = _pick("SMTP_FROM_NAME", "QUENEXX - Smart Queue System").strip('"')
    return {
        "host": host,
        "port": port,
        "secure": secure,
        "username": username,
        "password": password,
        "from_email": from_email,
        "from_name": from_name,
    }


def save_smtp_config(
    host: str,
    port: int,
    secure: bool,
    username: str,
    password: Optional[str],
    from_email: str,
    from_name: str,
) -> None:
    clean_host = (host or "smtp.gmail.com").strip()
    clean_user = (username or "").strip()
    existing_cfg = get_smtp_config()
    clean_pass = (password if (password and password.strip()) else existing_cfg["password"]).strip()
    if "gmail" in clean_host.lower() or len(clean_pass.replace(" ", "")) == 16:
        clean_pass = clean_pass.replace(" ", "")
    clean_from_email = (from_email or "").strip() or clean_user
    clean_from_name = (from_name or "QUENEXX - Smart Queue System").strip()

    updates = {
        "SMTP_HOST": clean_host,
        "SMTP_PORT": str(port),
        "SMTP_SECURE": "true" if (secure or port == 465) else "false",
        "SMTP_USERNAME": clean_user,
        "SMTP_PASSWORD": clean_pass,
        "SMTP_FROM_EMAIL": clean_from_email,
        "SMTP_FROM_NAME": clean_from_name,
    }
    conn = get_connection()
    try:
        for k, v in updates.items():
            conn.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (k, v),
            )
        conn.commit()
    finally:
        conn.close()
    _upsert_env_vars(updates)


def is_smtp_configured() -> bool:
    cfg = get_smtp_config()
    if not cfg["host"] or not cfg["username"]:
        return False
    # Local test relay may omit password; hosted SMTP requires password
    if cfg["host"] in ("127.0.0.1", "localhost") and not cfg["password"]:
        return True
    return bool(cfg["password"])


def _mask_email(email: str) -> str:
    if not email or "@" not in email:
        return "configured"
    user, domain = email.split("@", 1)
    if len(user) <= 2:
        return f"**@{domain}"
    return f"{user[:2]}****@{domain}"


def get_smtp_status() -> Dict[str, Any]:
    cfg = get_smtp_config()
    configured = is_smtp_configured()
    return {
        "isConfigured": configured,
        "host": cfg["host"] or "Not Configured",
        "port": cfg["port"],
        "secure": cfg["secure"],
        "username": cfg["username"],
        "usernameMasked": _mask_email(cfg["username"]) if cfg["username"] else "None",
        "fromEmail": cfg["from_email"],
        "fromName": cfg["from_name"],
        "backend": os.getenv("EMAIL_BACKEND_CONFIGURATION") or "python_smtplib",
    }


def _get_ordinal(n: int) -> str:
    s = ["th", "st", "nd", "rd"]
    v = n % 100
    if 10 <= v <= 20:
        return "th"
    return s[v % 10] if (v % 10) < 4 else "th"


def _format_ist_datetime(iso_str: Optional[str] = None) -> str:
    try:
        if iso_str:
            dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        else:
            dt = datetime.now(timezone.utc)
        return dt.astimezone(IST).strftime("%d/%m/%Y, %I:%M:%S %p")
    except Exception:
        return datetime.now(IST).strftime("%d/%m/%Y, %I:%M:%S %p")


def _format_ist_time(iso_str: Optional[str] = None) -> str:
    try:
        if iso_str:
            dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        else:
            dt = datetime.now(timezone.utc)
        return dt.astimezone(IST).strftime("%I:%M:%S %p")
    except Exception:
        return datetime.now(IST).strftime("%I:%M:%S %p")


def _render_email_template(
    title: str,
    content_html: str,
    subtitle: Optional[str] = None,
    main_badge: Optional[Dict[str, str]] = None,
    action_button: Optional[Dict[str, str]] = None,
) -> str:
    subtitle_html = (
        f'<p style="color:#64748B; font-size: 14px; line-height: 1.5; margin-top:-6px;">{subtitle}</p>'
        if subtitle
        else ""
    )

    badge_html = ""
    if main_badge:
        extra_html = (
            f'<div style="font-size:12px; color:#64748B; margin-top:4px;">{main_badge["extra"]}</div>'
            if main_badge.get("extra")
            else ""
        )
        badge_html = f"""
        <div class="badge-card">
          <div class="badge-label">{main_badge.get("label", "Your Token Number")}</div>
          <div class="badge-token">{main_badge["value"]}</div>
          {extra_html}
        </div>
        """

    button_html = ""
    if action_button:
        button_html = f"""
        <div class="button-container">
          <a href="{action_button["url"]}" class="action-button">{action_button["text"]}</a>
        </div>
        """

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>{title}</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; background-color: #F8FAFC; margin: 0; padding: 20px; color: #1E293B; }}
    .container {{ max-width: 580px; margin: 0 auto; background: #FFFFFF; border-radius: 12px; overflow: hidden; box-shadow: 0 4px 16px rgba(0,0,0,0.06); border: 1px solid #E2E8F0; }}
    .header {{ background: linear-gradient(135deg, #7E004B 0%, #9B175B 100%); color: #FFFFFF; padding: 24px; text-align: center; }}
    .header h1 {{ margin: 0 0 6px 0; font-size: 22px; font-weight: 700; letter-spacing: 0.5px; }}
    .header p {{ margin: 0; font-size: 13px; opacity: 0.9; }}
    .body-content {{ padding: 28px 24px; }}
    .badge-card {{ background: #FDF2F8; border: 2px dashed #9B175B; border-radius: 10px; padding: 18px; text-align: center; margin: 20px 0; }}
    .badge-token {{ font-size: 36px; font-weight: 800; color: #7E004B; letter-spacing: 2px; line-height: 1.1; margin: 6px 0; }}
    .badge-label {{ font-size: 11px; text-transform: uppercase; font-weight: 700; color: #9B175B; letter-spacing: 1px; }}
    .details-table {{ width: 100%; border-collapse: collapse; margin: 20px 0; font-size: 14px; }}
    .details-table td {{ padding: 10px 12px; border-bottom: 1px solid #F1F5F9; }}
    .details-table td.label {{ font-weight: 600; color: #64748B; width: 40%; }}
    .details-table td.value {{ font-weight: 600; color: #0F172A; }}
    .button-container {{ text-align: center; margin: 28px 0 10px 0; }}
    .action-button {{ display: inline-block; background: #7E004B; color: #FFFFFF !important; font-size: 14px; font-weight: 600; text-decoration: none; padding: 12px 28px; border-radius: 8px; box-shadow: 0 2px 6px rgba(126, 0, 75, 0.3); }}
    .footer {{ background: #F8FAFC; border-top: 1px solid #E2E8F0; padding: 18px 24px; text-align: center; font-size: 12px; color: #94A3B8; }}
    .footer p {{ margin: 4px 0; }}
    .urgent-box {{ background: #FEF2F2; border-left: 4px solid #DC2626; padding: 14px; border-radius: 6px; margin: 18px 0; font-size: 14px; color: #991B1B; font-weight: 500; }}
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <h1>QUENEXX</h1>
      <p>Smart Queue Management System • Digital Campus Services</p>
    </div>
    <div class="body-content">
      <h2 style="margin-top:0; color:#0F172A; font-size: 20px;">{title}</h2>
      {subtitle_html}
      {badge_html}
      {content_html}
      {button_html}
    </div>
    <div class="footer">
      <p><strong>QUENEXX Smart Campus &amp; Digital Services</strong></p>
      <p style="font-size: 11px; margin-top: 8px;">This is an automated notification from QUENEXX. Please do not reply directly to this email.</p>
    </div>
  </div>
</body>
</html>"""


def _log_email_record(
    log_id: str,
    email_type: str,
    recipient_email: str,
    recipient_name: str,
    subject: str,
    status: str,
    error: Optional[str],
    timestamp: str,
) -> None:
    conn = get_connection()
    try:
        conn.execute(
            """
            INSERT INTO email_logs (id, type, recipientEmail, recipientName, subject, status, error, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (log_id, email_type, recipient_email, recipient_name, subject, status, error, timestamp),
        )
        conn.commit()
    finally:
        conn.close()


def send_email(
    email_type: str,
    recipient_email: str,
    recipient_name: str,
    subject: str,
    html_content: str,
    plain_text: Optional[str] = None,
    dedup_key: Optional[str] = None,
    dedup_window_seconds: int = 20,
    high_priority: bool = False,
    async_dispatch: bool = False,
) -> Dict[str, Any]:
    now_ts = time.time()
    log_id = f"EML-{int(now_ts * 1000)}-{random.randint(100, 999)}"
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    # Deduplication check
    if dedup_key and dedup_window_seconds > 0:
        last_sent = _deduplication_cache.get(dedup_key)
        if last_sent and (now_ts - last_sent) < dedup_window_seconds:
            print(f"[QUENEXX EMAIL] Skipping duplicate email for key: {dedup_key}")
            return {"success": True, "duplicateSkipped": True}
        _deduplication_cache[dedup_key] = now_ts

    # Validate email address format
    if not recipient_email or "@" not in recipient_email:
        err = "Invalid recipient email address."
        _log_email_record(
            log_id, email_type, recipient_email or "unknown", recipient_name or "", subject, "FAILED", err, now_iso
        )
        return {"success": False, "error": err}

    # If SMTP is NOT configured, record as SIMULATED_NO_CREDENTIALS
    if not is_smtp_configured():
        warning = "SMTP credentials not configured in .env. Real email delivery skipped."
        print(f"[QUENEXX EMAIL] {warning} To: {recipient_email} | Subject: {subject}")
        _log_email_record(
            log_id, email_type, recipient_email, recipient_name or "", subject, "SIMULATED_NO_CREDENTIALS", warning, now_iso
        )
        return {
            "success": False,
            "notConfigured": True,
            "message": warning,
            "logId": log_id,
        }

    # Enforce @gmail.com-only delivery on external SMTP relays to protect daily quota
    cfg_check = get_smtp_config()
    smtp_host_l = (cfg_check.get("host") or "").lower()
    clean_recipient = recipient_email.lower().strip()
    if not clean_recipient.endswith("@gmail.com") and smtp_host_l not in ("127.0.0.1", "localhost"):
        notice = f"External SMTP restricted to @gmail.com recipients only (skipped {recipient_email})."
        print(f"[QUENEXX EMAIL] {notice}")
        _log_email_record(
            log_id, email_type, recipient_email, recipient_name or "", subject, "SIMULATED_NO_CREDENTIALS", notice, now_iso
        )
        return {
            "success": True,
            "domainSkipped": True,
            "message": notice,
            "logId": log_id,
        }

    def _dispatch_sync() -> Dict[str, Any]:
        cfg = get_smtp_config()
        host = cfg["host"]
        port = cfg["port"]
        secure = cfg["secure"]
        username = cfg["username"]
        password = cfg["password"]
        from_name = cfg["from_name"]
        from_email = cfg["from_email"]

        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = formataddr((from_name, from_email))
        msg["To"] = recipient_email
        if high_priority:
            msg["X-Priority"] = "1 (Highest)"
            msg["X-MSMail-Priority"] = "High"
            msg["Importance"] = "High"
        msg.attach(MIMEText(plain_text or subject, "plain", "utf-8"))
        msg.attach(MIMEText(html_content, "html", "utf-8"))

        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

        max_attempts = 2
        for attempt in range(1, max_attempts + 1):
            try:
                if secure:
                    with smtplib.SMTP_SSL(host, port, timeout=12, context=ssl_context) as server:
                        server.ehlo()
                        if username and password and (server.has_extn("AUTH") or host not in ("127.0.0.1", "localhost")):
                            server.login(username, password)
                        server.sendmail(from_email, [recipient_email], msg.as_string())
                else:
                    with smtplib.SMTP(host, port, timeout=12) as server:
                        server.ehlo()
                        if server.has_extn("STARTTLS"):
                            server.starttls(context=ssl_context)
                            server.ehlo()
                        if username and password and (server.has_extn("AUTH") or host not in ("127.0.0.1", "localhost")):
                            server.login(username, password)
                        server.sendmail(from_email, [recipient_email], msg.as_string())

                message_id = msg.get("Message-ID") or f"smtp-{log_id}"
                print(f"[QUENEXX EMAIL SENT] Type: {email_type} | To: {recipient_email} | LogId: {log_id}")
                _log_email_record(
                    log_id, email_type, recipient_email, recipient_name or "", subject, "SENT", None, now_iso
                )
                return {"success": True, "messageId": message_id, "logId": log_id}
            except Exception as exc:
                err_msg = str(exc)
                print(f"[QUENEXX EMAIL ERROR] Attempt {attempt} failed: {err_msg}")
                if attempt >= max_attempts:
                    _log_email_record(
                        log_id, email_type, recipient_email, recipient_name or "", subject, "FAILED", err_msg, now_iso
                    )
                    return {"success": False, "error": err_msg, "logId": log_id}
                time.sleep(0.5)

        return {"success": False, "error": "Unknown email error", "logId": log_id}

    if async_dispatch:
        threading.Thread(target=_dispatch_sync, daemon=True).start()
        return {"success": True, "queuedFast": True, "logId": log_id}

    return _dispatch_sync()


# =============================================================================
# SPECIFIC REQUIRED EMAIL HANDLERS (Emails 1 to 8)
# =============================================================================

def send_registration_otp_email(
    name: str,
    email: str,
    phone: str,
    otp_code: str,
    role: str = "student",
    roll_number: Optional[str] = None,
    expiry_minutes: int = 10,
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"
    verify_url = f"{client_url}/verify-otp?email={email}"
    roll_row = f'<tr><td class="label">Roll Number</td><td class="value">{roll_number}</td></tr>' if roll_number else ""

    html = _render_email_template(
        title="Verify Your QUENEXX Registration OTP",
        subtitle=f"A 6-digit OTP has been sent to your mobile number ({phone}) and this email.",
        main_badge={
            "label": f"Verification OTP (Valid {expiry_minutes} Min)",
            "value": otp_code,
            "extra": f"Account Role: {role.title()}",
        },
        content_html=f"""
          <p>Hello <strong>{name}</strong>,</p>
          <p>Enter the 6-digit One-Time Password (OTP) above to verify your mobile number and activate your QUENEXX account.</p>
          <table class="details-table">
            <tr><td class="label">Full Name</td><td class="value">{name}</td></tr>
            {roll_row}
            <tr><td class="label">Registered Email</td><td class="value">{email}</td></tr>
            <tr><td class="label">Registered Mobile</td><td class="value">{phone}</td></tr>
            <tr><td class="label">OTP Expires In</td><td class="value">{expiry_minutes} minutes</td></tr>
          </table>
          <div class="urgent-box">
            🔒 Never share this OTP with anyone. If you did not initiate this registration, ignore this message.
          </div>
        """,
        action_button={"text": "Verify OTP Now →", "url": verify_url},
    )

    return send_email(
        email_type="REGISTRATION_OTP",
        recipient_email=email,
        recipient_name=name,
        subject=f"[QUENEXX] Your Registration OTP: {otp_code}",
        html_content=html,
        plain_text=f"QUENEXX Registration OTP for {name}: {otp_code} (valid {expiry_minutes} min). Also sent via SMS to {phone}.",
        dedup_key=None,
        dedup_window_seconds=0,
        high_priority=True,
        async_dispatch=False,
    )


def send_user_registration_email(
    name: str,
    email: str,
    roll_number: Optional[str] = None,
    verification_link: Optional[str] = None,
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"
    access_url = verification_link or client_url
    roll_row = f'<tr><td class="label">Roll Number</td><td class="value">{roll_number}</td></tr>' if roll_number else ""

    html = _render_email_template(
        title=f"Welcome to QUENEXX, {name}!",
        subtitle="Your student account has been registered successfully on the QUENEXX Smart Queue System.",
        content_html=f"""
          <p>Hello <strong>{name}</strong>,</p>
          <p>Welcome to the QUENEXX Smart Queue Ecosystem. You can issue campus tokens online (up to 2 tokens per counter per day), monitor live wait times powered by the <strong>Erlang-C Queueing Model</strong>, and receive instant alerts when your turn is called.</p>
          <table class="details-table">
            <tr><td class="label">Full Name</td><td class="value">{name}</td></tr>
            {roll_row}
            <tr><td class="label">Registered Email</td><td class="value">{email}</td></tr>
            <tr><td class="label">System Role</td><td class="value">Student / Campus Member</td></tr>
            <tr><td class="label">Registration Status</td><td class="value" style="color:#059669;">Verified &amp; Active</td></tr>
          </table>
          <p style="font-size: 14px; color: #475569;">Click the button below to sign in and generate queue tokens for campus service desks.</p>
        """,
        action_button={"text": "Access Student Portal →", "url": access_url},
    )

    return send_email(
        email_type="USER_REGISTRATION",
        recipient_email=email,
        recipient_name=name,
        subject="Welcome to QUENEXX – Registration Confirmation",
        html_content=html,
        plain_text=f"Welcome to QUENEXX, {name} (Roll: {roll_number or 'N/A'})! Your student registration is complete. Access the portal at {access_url}",
        dedup_key=f"reg_{email}",
    )


def send_token_generated_email(
    student_name: str,
    student_email: str,
    token_id: str,
    department_name: str,
    counter_label: Optional[str],
    position: int,
    wait_minutes: int,
    created_at: Optional[str] = None,
    roll_number: Optional[str] = None,
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"
    formatted_date = _format_ist_datetime(created_at)
    roll_row = f'<tr><td class="label">Roll Number</td><td class="value">{roll_number}</td></tr>' if roll_number else ""

    html = _render_email_template(
        title="Your Queue Token Has Been Issued!",
        subtitle="Keep this email handy. You will receive an instant alert when your token is called.",
        main_badge={
            "label": "Virtual Campus Token",
            "value": token_id,
            "extra": f"Position in Queue: {position}{_get_ordinal(position)} in line",
        },
        content_html=f"""
          <table class="details-table">
            <tr><td class="label">Student Name</td><td class="value">{student_name}</td></tr>
            {roll_row}
            <tr><td class="label">Department / Service</td><td class="value">{department_name}</td></tr>
            <tr><td class="label">Assigned Desk / Lane</td><td class="value">{counter_label or 'Assigned automatically upon call'}</td></tr>
            <tr><td class="label">Current Position</td><td class="value" style="color:#7E004B; font-weight:700;">#{position} ({max(0, position - 1)} people ahead)</td></tr>
            <tr><td class="label">Est. Waiting Time</td><td class="value" style="color:#D97706; font-weight:700;">≈ {wait_minutes} minutes (Erlang-C Prediction)</td></tr>
            <tr><td class="label">Issued Timestamp</td><td class="value">{formatted_date} IST</td></tr>
          </table>
          <div style="background:#F0F9FF; border-left:4px solid #0284C7; padding:12px; border-radius:6px; font-size:13px; color:#0369A1; margin:16px 0;">
            💡 <strong>Live Sync:</strong> You do not need to stand in physical lines. Watch the live display board on your portal. We will notify you again when your turn approaches!
          </div>
        """,
        action_button={"text": "View Live Queue Status →", "url": client_url},
    )

    return send_email(
        email_type="TOKEN_GENERATION",
        recipient_email=student_email,
        recipient_name=student_name,
        subject=f"[QUENEXX] Token Issued: {token_id} ({department_name})",
        html_content=html,
        plain_text=f"Token {token_id} issued for {student_name}. Department: {department_name}. Position: {position}. Est Wait: {wait_minutes} min.",
        dedup_key=f"token_gen_{token_id}",
    )


def send_token_called_email(
    student_name: str,
    student_email: str,
    token_id: str,
    counter_name: str,
    counter_label: str,
    department_name: str,
    timestamp: Optional[str] = None,
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"
    formatted_time = _format_ist_time(timestamp)

    html = _render_email_template(
        title="YOUR TOKEN HAS BEEN CALLED!",
        subtitle="Please proceed immediately to your assigned counter desk.",
        main_badge={
            "label": "NOW SERVING",
            "value": token_id,
            "extra": f"Proceed to {counter_name}",
        },
        content_html=f"""
          <div class="urgent-box">
            🚨 <strong>Attention {student_name}:</strong> Your token <strong>{token_id}</strong> is active right now. Please proceed directly to <strong>{counter_name} ({counter_label})</strong> for your service.
          </div>
          <table class="details-table">
            <tr><td class="label">Student Name</td><td class="value">{student_name}</td></tr>
            <tr><td class="label">Token Number</td><td class="value" style="color:#7E004B; font-weight:800; font-size:16px;">{token_id}</td></tr>
            <tr><td class="label">Assigned Counter</td><td class="value" style="color:#059669; font-weight:800; font-size:16px;">{counter_name} ({counter_label})</td></tr>
            <tr><td class="label">Department / Section</td><td class="value">{department_name}</td></tr>
            <tr><td class="label">Call Timestamp</td><td class="value">{formatted_time} IST</td></tr>
          </table>
          <p style="font-size:13px; color:#64748B;">
            <em>Note: If you do not arrive within 3 minutes, the desk officer may call the next student or place your token on temporary hold.</em>
          </p>
        """,
        action_button={"text": "Open Token Pass →", "url": client_url},
    )

    return send_email(
        email_type="TOKEN_CALLED",
        recipient_email=student_email,
        recipient_name=student_name,
        subject="Your QUENEXX Token Has Been Called!",
        html_content=html,
        plain_text=f"URGENT: Your QUENEXX Token {token_id} has been called at {counter_name} ({counter_label})! Please proceed immediately.",
        dedup_key=f"token_called_{token_id}_{int(time.time() * 1000)}",
        high_priority=True,
        async_dispatch=True,
    )


def send_urgent_grace_recall_email(
    student_name: str,
    student_email: str,
    token_id: str,
    counter_name: str,
    counter_label: str,
    department_name: str,
    remaining_seconds: int,
    recall_count: int,
) -> Dict[str, Any]:
    """Fast high-priority repeated email alert when <= 10% of counter grace time remains."""
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"
    formatted_time = _format_ist_time()

    html = _render_email_template(
        title=f"URGENT FINAL RECALL #{recall_count} – GRACE TIME ENDING!",
        subtitle=f"Less than 10% grace time left ({max(0, remaining_seconds)}s remaining). Proceed immediately!",
        main_badge={
            "label": f"CRITICAL RECALL #{recall_count}",
            "value": token_id,
            "extra": f"HURRY TO {counter_name} • {max(0, remaining_seconds)}s LEFT",
        },
        content_html=f"""
          <div class="urgent-box">
            🚨 <strong>FINAL CALL ({max(0, remaining_seconds)}s left):</strong> Your token <strong>{token_id}</strong> is in its final 10% grace window! Please report immediately to <strong>{counter_name} ({counter_label})</strong> before your turn is skipped.
          </div>
          <table class="details-table">
            <tr><td class="label">Student Name</td><td class="value">{student_name}</td></tr>
            <tr><td class="label">Token Number</td><td class="value" style="color:#DC2626; font-weight:800; font-size:16px;">{token_id}</td></tr>
            <tr><td class="label">Assigned Counter</td><td class="value" style="color:#059669; font-weight:800;">{counter_name} ({counter_label})</td></tr>
            <tr><td class="label">Department</td><td class="value">{department_name}</td></tr>
            <tr><td class="label">Urgent Recall #</td><td class="value" style="color:#DC2626; font-weight:800;">Call #{recall_count} at {formatted_time} IST</td></tr>
          </table>
        """,
        action_button={"text": "View Live Token Pass →", "url": client_url},
    )

    return send_email(
        email_type="TOKEN_CALLED",
        recipient_email=student_email,
        recipient_name=student_name,
        subject=f"🚨 URGENT RECALL #{recall_count}: QUENEXX Token {token_id} ({max(0, remaining_seconds)}s Left!)",
        html_content=html,
        plain_text=f"URGENT RECALL #{recall_count}: Only {max(0, remaining_seconds)}s grace time left for Token {token_id} at {counter_name}! Report immediately.",
        dedup_key=None,
        dedup_window_seconds=0,
        high_priority=True,
        async_dispatch=True,
    )


def send_turn_approaching_email(
    student_name: str,
    student_email: str,
    token_id: str,
    department_name: str,
    tokens_ahead: int,
    est_minutes: int,
) -> Dict[str, Any]:
    plural = "s" if tokens_ahead > 1 else ""
    are_is = "s are" if tokens_ahead > 1 else " is"

    html = _render_email_template(
        title="Your Turn Is Approaching!",
        subtitle=f"Only {tokens_ahead} token{plural} ahead of you in line.",
        main_badge={
            "label": "Token Preparing",
            "value": token_id,
            "extra": f"Estimated Wait: ≈ {est_minutes} min",
        },
        content_html=f"""
          <p>Hello <strong>{student_name}</strong>,</p>
          <p>This is a quick heads-up: only <strong>{tokens_ahead} student{are_is}</strong> currently ahead of you in the <strong>{department_name}</strong> queue.</p>
          <p>Please make your way toward the counter lounge so you are ready when your number is called on the overhead display.</p>
        """,
    )

    return send_email(
        email_type="TOKEN_APPROACHING",
        recipient_email=student_email,
        recipient_name=student_name,
        subject=f"[QUENEXX Alert] Your Turn Is Near – Token {token_id}",
        html_content=html,
        plain_text=f"Heads-up {student_name}: Only {tokens_ahead} tokens remain ahead for token {token_id} ({department_name}). Please get ready.",
        dedup_key=f"approaching_{token_id}",
    )


def send_staff_application_received_email(
    staff_name: str,
    staff_email: str,
    department: str,
    requested_counter: Optional[str],
) -> Dict[str, Any]:
    html = _render_email_template(
        title="Staff Registration Received (Pending Approval)",
        subtitle="Your counter desk operator registration has been submitted to administration.",
        content_html=f"""
          <p>Dear <strong>{staff_name}</strong>,</p>
          <p>Thank you for registering as a Counter Staff member for <strong>QUENEXX</strong>.</p>
          <table class="details-table">
            <tr><td class="label">Staff Name</td><td class="value">{staff_name}</td></tr>
            <tr><td class="label">Official Email</td><td class="value">{staff_email}</td></tr>
            <tr><td class="label">Department</td><td class="value">{department}</td></tr>
            <tr><td class="label">Requested Desk</td><td class="value">{requested_counter or 'Pending Assignment'}</td></tr>
            <tr><td class="label">Account Status</td><td class="value" style="color:#D97706; font-weight:700;">PENDING ADMINISTRATOR APPROVAL</td></tr>
          </table>
          <div style="background:#FFFBEB; border-left:4px solid #D97706; padding:12px; border-radius:6px; font-size:13px; color:#92400E; margin:16px 0;">
            🔒 For security and compliance, desk operator dashboards require verification from the Chief Administrator. You will receive an official approval email with your login instructions as soon as your access is granted.
          </div>
        """,
    )

    return send_email(
        email_type="STAFF_REGISTRATION",
        recipient_email=staff_email,
        recipient_name=staff_name,
        subject="QUENEXX Staff Application Received – Awaiting Approval",
        html_content=html,
        plain_text=f"Dear {staff_name}, your staff registration for {department} is awaiting administrator approval.",
        dedup_key=f"staff_reg_{staff_email}",
    )


def send_admin_new_staff_notification_email(
    admin_email: str,
    staff_name: str,
    staff_email: str,
    department: str,
    requested_counter: Optional[str],
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"

    html = _render_email_template(
        title="New Staff Application Awaiting Approval",
        subtitle="A new counter desk operator has applied for system access.",
        content_html=f"""
          <p>Chief Administrator,</p>
          <p>A new staff registration has been submitted and is waiting for your review in the <strong>Staff Management</strong> panel:</p>
          <table class="details-table">
            <tr><td class="label">Staff Applicant</td><td class="value">{staff_name}</td></tr>
            <tr><td class="label">Email Address</td><td class="value">{staff_email}</td></tr>
            <tr><td class="label">Department</td><td class="value">{department}</td></tr>
            <tr><td class="label">Requested Desk</td><td class="value">{requested_counter or 'Not specified'}</td></tr>
          </table>
          <p style="font-size:13px; color:#475569;">Please log in to the Head Admin Console to verify credentials, assign a counter desk, and activate this account.</p>
        """,
        action_button={"text": "Open Staff Management Panel →", "url": client_url},
    )

    return send_email(
        email_type="STAFF_REGISTRATION",
        recipient_email=admin_email,
        recipient_name="Head Administrator",
        subject=f"[Action Required] New Staff Application: {staff_name} ({department})",
        html_content=html,
        plain_text=f"New staff application from {staff_name} ({staff_email}) for {department}. Please review in the Staff Management console.",
        dedup_key=f"admin_notice_{staff_email}",
    )


def send_staff_approved_email(
    staff_name: str,
    staff_email: str,
    assigned_counter: Optional[str],
    department: Optional[str],
) -> Dict[str, Any]:
    client_url = os.getenv("CLIENT_URL") or "http://localhost:5000"

    html = _render_email_template(
        title="Congratulations! Your Staff Account Is Approved",
        subtitle="You now have full access to the QUENEXX Counter Console.",
        content_html=f"""
          <p>Dear <strong>{staff_name}</strong>,</p>
          <p>Your application to operate a service desk on the QUENEXX Smart Queue System has been officially <strong>APPROVED</strong> by the Chief Administrator.</p>
          <table class="details-table">
            <tr><td class="label">Staff Name</td><td class="value">{staff_name}</td></tr>
            <tr><td class="label">Assigned Desk</td><td class="value" style="color:#059669; font-weight:800; font-size:15px;">{assigned_counter or 'Counter Desk 1'}</td></tr>
            <tr><td class="label">Department</td><td class="value">{department or ''}</td></tr>
            <tr><td class="label">Account Status</td><td class="value" style="color:#059669; font-weight:700;">ACTIVE / VERIFIED</td></tr>
          </table>
          <p style="font-size:14px; color:#475569;">You may now log in using your registered email and password to begin calling tokens, managing queues, and serving students.</p>
        """,
        action_button={"text": "Launch Counter Console →", "url": client_url},
    )

    return send_email(
        email_type="STAFF_APPROVAL",
        recipient_email=staff_email,
        recipient_name=staff_name,
        subject="QUENEXX Staff Account Approved – Access Granted",
        html_content=html,
        plain_text=f"Dear {staff_name}, your staff account for {assigned_counter} has been approved. You may now log in to the Counter Console.",
        dedup_key=f"staff_appr_{staff_email}",
    )


def send_staff_rejected_email(
    staff_name: str,
    staff_email: str,
    department: Optional[str],
    reason: Optional[str],
) -> Dict[str, Any]:
    html = _render_email_template(
        title="Staff Application Status Update",
        subtitle="Important notice regarding your counter operator registration.",
        content_html=f"""
          <p>Dear <strong>{staff_name}</strong>,</p>
          <p>Thank you for your interest in operating a counter desk on the QUENEXX platform. After administrative review, we regret to inform you that your application for the <strong>{department or ''}</strong> desk could not be approved at this time.</p>
          <div style="background:#F1F5F9; border-left:4px solid #64748B; padding:12px; border-radius:6px; font-size:13px; color:#334155; margin:16px 0;">
            <strong>Reason for Decision:</strong><br>
            {reason or 'Counter desk allocations for this section have reached maximum capacity or credentials require departmental endorsement.'}
          </div>
          <p style="font-size:13px; color:#64748B;">For inquiries or clearance, please contact the Central Administration Office directly.</p>
        """,
    )

    return send_email(
        email_type="STAFF_REJECTION",
        recipient_email=staff_email,
        recipient_name=staff_name,
        subject="QUENEXX Staff Application Decision",
        html_content=html,
        plain_text=f"Dear {staff_name}, your staff registration for {department} could not be approved at this time.",
        dedup_key=f"staff_rej_{staff_email}",
    )


def send_token_cancelled_email(
    student_name: str,
    student_email: str,
    token_id: str,
    department_name: str,
) -> Dict[str, Any]:
    html = _render_email_template(
        title="Token Cancellation Notice",
        subtitle=f"Token {token_id} has been cancelled successfully.",
        content_html=f"""
          <p>Hello <strong>{student_name}</strong>,</p>
          <p>Your queue token <strong>{token_id}</strong> for <strong>{department_name}</strong> has been cancelled and removed from the active queue.</p>
          <p>If this was unintentional, you can issue another token within your daily limit from the student portal.</p>
        """,
    )

    return send_email(
        email_type="TOKEN_CANCELLATION",
        recipient_email=student_email,
        recipient_name=student_name,
        subject=f"[QUENEXX] Token Cancelled: {token_id}",
        html_content=html,
        plain_text=f"Token {token_id} for {student_name} ({department_name}) has been cancelled.",
        dedup_key=f"token_canc_{token_id}",
    )


def send_admin_test_email(target_email: str) -> Dict[str, Any]:
    formatted_time = _format_ist_datetime()
    from_identity = os.getenv("SMTP_FROM_EMAIL") or os.getenv("SMTP_USERNAME") or "Not Configured"

    html = _render_email_template(
        title="QUENEXX SMTP Diagnostic Test",
        subtitle="Live SMTP email delivery verification test.",
        content_html=f"""
          <p>This is a live test email sent from the <strong>QUENEXX - Smart Queue Management System</strong> administrative diagnostic console.</p>
          <table class="details-table">
            <tr><td class="label">SMTP Host</td><td class="value">{os.getenv("SMTP_HOST") or "Not Configured"}</td></tr>
            <tr><td class="label">SMTP Port</td><td class="value">{os.getenv("SMTP_PORT") or "587"}</td></tr>
            <tr><td class="label">Sender Identity</td><td class="value">{from_identity}</td></tr>
            <tr><td class="label">Test Time</td><td class="value">{formatted_time} IST</td></tr>
            <tr><td class="label">Status</td><td class="value" style="color:#059669; font-weight:700;">SMTP Transport Verified</td></tr>
          </table>
          <p style="font-size:13px; color:#475569;">All 7 automated email events (Token Generation, Call Next, Approvals, Cancellations) are active and ready to deliver real-time student notifications.</p>
        """,
    )

    return send_email(
        email_type="TEST_EMAIL",
        recipient_email=target_email,
        recipient_name="Administrator",
        subject="QUENEXX SMTP Test Email – Connection Successful",
        html_content=html,
        plain_text="QUENEXX SMTP Connection Successful! Live email notifications are operational.",
    )
