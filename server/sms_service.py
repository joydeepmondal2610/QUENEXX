import os
import re
import ssl
import json
import time
import base64
import random
import threading
import urllib.request
import urllib.parse
import urllib.error
from datetime import datetime, timezone
from typing import Optional, Dict, Any

from dotenv import dotenv_values
from server.db import get_connection
from server.email_service import _load_settings_map, _upsert_env_vars, ENV_PATH


def normalize_phone(raw_phone: Optional[str], default_country_code: str = "+91") -> str:
    """Normalize mobile number into E.164-like format (e.g. +919876543210). Returns '' if invalid."""
    if not raw_phone:
        return ""
    cleaned = re.sub(r"[\s\-\(\)\.]+", "", raw_phone.strip())
    if not cleaned:
        return ""

    if cleaned.startswith("+"):
        digits = re.sub(r"\D", "", cleaned[1:])
        return f"+{digits}" if 10 <= len(digits) <= 15 else ""

    digits = re.sub(r"\D", "", cleaned)
    if digits.startswith("0") and len(digits) == 11:
        digits = digits[1:]

    if len(digits) == 10:
        cc = default_country_code if default_country_code.startswith("+") else f"+{default_country_code}"
        return f"{cc}{digits}"

    if 11 <= len(digits) <= 15:
        return f"+{digits}"

    return ""


def mask_phone(phone: Optional[str]) -> str:
    norm = normalize_phone(phone) or (phone or "")
    if len(norm) <= 4:
        return "****"
    return f"{norm[:3]}****{norm[-4:]}"


def get_sms_config() -> Dict[str, str]:
    keys = (
        "SMS_PROVIDER",
        "TWILIO_ACCOUNT_SID",
        "TWILIO_API_KEY_SID",
        "TWILIO_AUTH_TOKEN",
        "TWILIO_FROM_NUMBER",
        "FAST2SMS_API_KEY",
        "FAST2SMS_ROUTE",
        "FAST2SMS_SENDER_ID",
        "SMS_WEBHOOK_URL",
        "SMS_WEBHOOK_API_KEY",
    )
    db_vals = _load_settings_map(keys)
    env_vals = dotenv_values(ENV_PATH) if ENV_PATH.exists() else {}
    return {
        k: (
            (db_vals.get(k) if (k in db_vals and db_vals.get(k) != "") else None)
            or (env_vals.get(k) if k in env_vals else os.getenv(k))
            or ""
        ).strip()
        for k in keys
    }


def save_sms_config(
    provider: str,
    twilio_sid: str = "",
    twilio_token: str = "",
    twilio_from: str = "",
    fast2sms_key: str = "",
    webhook_url: str = "",
    webhook_key: str = "",
    twilio_api_key_sid: Optional[str] = None,
) -> None:
    existing = get_sms_config()
    if twilio_api_key_sid is not None:
        final_api_key_sid = twilio_api_key_sid.strip()
    elif twilio_token.strip():
        # User pasted a new Auth Token; clear API Key SID unless re-set
        final_api_key_sid = ""
    else:
        final_api_key_sid = existing["TWILIO_API_KEY_SID"]

    updates = {
        "SMS_PROVIDER": (provider or "").strip().lower(),
        "TWILIO_ACCOUNT_SID": (twilio_sid or existing["TWILIO_ACCOUNT_SID"]).strip(),
        "TWILIO_API_KEY_SID": final_api_key_sid,
        "TWILIO_AUTH_TOKEN": (twilio_token if twilio_token.strip() else existing["TWILIO_AUTH_TOKEN"]).strip(),
        "TWILIO_FROM_NUMBER": (twilio_from or existing["TWILIO_FROM_NUMBER"]).strip(),
        "FAST2SMS_API_KEY": (fast2sms_key if fast2sms_key.strip() else existing["FAST2SMS_API_KEY"]).strip(),
        "SMS_WEBHOOK_URL": (webhook_url or existing["SMS_WEBHOOK_URL"]).strip(),
        "SMS_WEBHOOK_API_KEY": (webhook_key if webhook_key.strip() else existing["SMS_WEBHOOK_API_KEY"]).strip(),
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


def _detect_sms_provider() -> str:
    cfg = get_sms_config()
    explicit = cfg["SMS_PROVIDER"].lower()
    if explicit in ("twilio", "fast2sms", "webhook"):
        return explicit
    if cfg["TWILIO_ACCOUNT_SID"] and cfg["TWILIO_AUTH_TOKEN"] and cfg["TWILIO_FROM_NUMBER"]:
        return "twilio"
    if cfg["FAST2SMS_API_KEY"]:
        return "fast2sms"
    if cfg["SMS_WEBHOOK_URL"]:
        return "webhook"
    return "standby"


def is_sms_configured() -> bool:
    cfg = get_sms_config()
    provider = _detect_sms_provider()
    if provider == "twilio":
        return bool(cfg["TWILIO_ACCOUNT_SID"] and cfg["TWILIO_AUTH_TOKEN"] and cfg["TWILIO_FROM_NUMBER"])
    if provider == "fast2sms":
        return bool(cfg["FAST2SMS_API_KEY"])
    if provider == "webhook":
        return bool(cfg["SMS_WEBHOOK_URL"])
    return False


def get_sms_status() -> Dict[str, Any]:
    cfg = get_sms_config()
    provider = _detect_sms_provider()
    configured = is_sms_configured()
    sender = cfg["TWILIO_FROM_NUMBER"] or cfg["FAST2SMS_SENDER_ID"] or "QUENEXX"
    return {
        "isConfigured": configured,
        "provider": provider.upper() if configured else "STANDBY (No Gateway Keys)",
        "rawProvider": provider,
        "senderId": sender,
        "twilioSid": cfg["TWILIO_ACCOUNT_SID"],
        "twilioFrom": cfg["TWILIO_FROM_NUMBER"],
        "webhookUrl": cfg["SMS_WEBHOOK_URL"],
        "backend": "python_urllib_sms",
    }


def _log_sms_record(
    log_id: str,
    sms_type: str,
    recipient_phone: str,
    recipient_name: str,
    message: str,
    provider: str,
    status: str,
    error: Optional[str],
    timestamp: str,
) -> None:
    conn = get_connection()
    try:
        conn.execute(
            """
            INSERT INTO sms_logs (id, type, recipientPhone, recipientName, message, provider, status, error, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                log_id,
                sms_type,
                recipient_phone,
                recipient_name,
                message,
                provider,
                status,
                error,
                timestamp,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def send_sms(
    sms_type: str,
    recipient_phone: str,
    recipient_name: str,
    message: str,
    async_dispatch: bool = False,
) -> Dict[str, Any]:
    now_ts = time.time()
    log_id = f"SMS-{int(now_ts * 1000)}-{random.randint(100, 999)}"
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    normalized_phone = normalize_phone(recipient_phone)
    provider = _detect_sms_provider()

    if not normalized_phone:
        err = f"Invalid mobile number: '{recipient_phone}'"
        _log_sms_record(
            log_id,
            sms_type,
            recipient_phone or "unknown",
            recipient_name or "",
            message,
            provider,
            "FAILED",
            err,
            now_iso,
        )
        return {"success": False, "error": err, "logId": log_id}

    if not is_sms_configured():
        warning = "SMS gateway credentials not configured in .env. Real carrier SMS skipped."
        print(f"[QUENEXX SMS] {warning} To: {normalized_phone} | Message: {message}")
        _log_sms_record(
            log_id,
            sms_type,
            normalized_phone,
            recipient_name or "",
            message,
            "standby",
            "SIMULATED_NO_CREDENTIALS",
            warning,
            now_iso,
        )
        return {
            "success": False,
            "notConfigured": True,
            "message": warning,
            "logId": log_id,
            "recipientPhone": normalized_phone,
        }

    def _dispatch_sync() -> Dict[str, Any]:
        cfg = get_sms_config()
        ssl_context = ssl.create_default_context()
        try:
            if provider == "twilio":
                sid = cfg["TWILIO_ACCOUNT_SID"]
                auth_user = cfg["TWILIO_API_KEY_SID"] or sid
                token = cfg["TWILIO_AUTH_TOKEN"]
                from_num = cfg["TWILIO_FROM_NUMBER"]
                url = f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"
                data = urllib.parse.urlencode(
                    {"To": normalized_phone, "From": from_num, "Body": message}
                ).encode("utf-8")
                auth = base64.b64encode(f"{auth_user}:{token}".encode("utf-8")).decode("ascii")
                req = urllib.request.Request(
                    url,
                    data=data,
                    headers={
                        "Authorization": f"Basic {auth}",
                        "Content-Type": "application/x-www-form-urlencoded",
                    },
                    method="POST",
                )
            elif provider == "fast2sms":
                api_key = cfg["FAST2SMS_API_KEY"]
                route = cfg["FAST2SMS_ROUTE"] or "q"
                local_10 = re.sub(r"\D", "", normalized_phone)[-10:]
                url = "https://www.fast2sms.com/dev/bulkV2"
                payload = json.dumps(
                    {"route": route, "message": message, "language": "english", "numbers": local_10}
                ).encode("utf-8")
                req = urllib.request.Request(
                    url,
                    data=payload,
                    headers={"authorization": api_key, "Content-Type": "application/json"},
                    method="POST",
                )
            else:
                webhook_url = cfg["SMS_WEBHOOK_URL"]
                webhook_key = cfg["SMS_WEBHOOK_API_KEY"]
                headers = {"Content-Type": "application/json"}
                if webhook_key:
                    headers["Authorization"] = f"Bearer {webhook_key}"
                payload = json.dumps(
                    {
                        "to": normalized_phone,
                        "name": recipient_name,
                        "type": sms_type,
                        "message": message,
                        "sender": "QUENEXX",
                    }
                ).encode("utf-8")
                req = urllib.request.Request(webhook_url, data=payload, headers=headers, method="POST")

            with urllib.request.urlopen(req, timeout=10, context=ssl_context) as resp:
                resp_body = resp.read().decode("utf-8", errors="ignore")
                print(f"[QUENEXX SMS SENT] Provider: {provider} | To: {normalized_phone} | Resp: {resp_body[:120]}")
                _log_sms_record(
                    log_id, sms_type, normalized_phone, recipient_name or "", message, provider, "SENT", None, now_iso
                )
                return {"success": True, "logId": log_id, "recipientPhone": normalized_phone}
        except urllib.error.HTTPError as exc:
            raw_body = ""
            try:
                raw_body = exc.read().decode("utf-8", errors="ignore")
                parsed = json.loads(raw_body)
                detail = parsed.get("message") or parsed.get("error") or raw_body
                code_num = parsed.get("code")
                err_msg = f"HTTP {exc.code} (Twilio Code {code_num}): {detail}" if code_num else f"HTTP {exc.code}: {detail}"
            except Exception:
                err_msg = f"HTTP {exc.code}: {raw_body or exc.reason}"
            print(f"[QUENEXX SMS ERROR] Provider: {provider} | Error: {err_msg}")
            _log_sms_record(
                log_id, sms_type, normalized_phone, recipient_name or "", message, provider, "FAILED", err_msg, now_iso
            )
            return {"success": False, "error": err_msg, "logId": log_id}
        except Exception as exc:
            err_msg = str(exc)
            print(f"[QUENEXX SMS ERROR] Provider: {provider} | Error: {err_msg}")
            _log_sms_record(
                log_id, sms_type, normalized_phone, recipient_name or "", message, provider, "FAILED", err_msg, now_iso
            )
            return {"success": False, "error": err_msg, "logId": log_id}

    if async_dispatch:
        threading.Thread(target=_dispatch_sync, daemon=True).start()
        return {"success": True, "queuedFast": True, "logId": log_id, "recipientPhone": normalized_phone}

    return _dispatch_sync()


# =============================================================================
# SPECIFIC SMS NOTIFICATION HANDLERS
# =============================================================================

def send_registration_otp_sms(
    name: str,
    phone: str,
    otp_code: str,
    expiry_minutes: int = 10,
) -> Dict[str, Any]:
    msg = (
        f"QUENEXX Verification: Your OTP is {otp_code} (valid {expiry_minutes} min). "
        f"Enter this code to activate registration for {name}. Do not share OTP."
    )
    return send_sms("OTP_VERIFICATION", phone, name, msg, async_dispatch=False)


def send_registration_confirmed_sms(
    name: str,
    phone: str,
    roll_number: Optional[str] = None,
    pending_staff: bool = False,
) -> Dict[str, Any]:
    if pending_staff:
        msg = f"QUENEXX: Mobile & Email verified for {name}. Your staff application is awaiting Head Admin approval."
    else:
        roll_part = f" (Roll: {roll_number})" if roll_number else ""
        msg = f"Welcome to QUENEXX, {name}{roll_part}! Registration verified. Max 2 tokens/counter/day."
    return send_sms("REGISTRATION_CONFIRMED", phone, name, msg, async_dispatch=True)


def send_token_generated_sms(
    student_name: str,
    phone: str,
    token_id: str,
    department_name: str,
    position: int,
    wait_minutes: int,
) -> Dict[str, Any]:
    msg = (
        f"QUENEXX Token {token_id} issued for {department_name}. "
        f"Position #{position}, Est Wait ~{wait_minutes} min. Wait comfortably!"
    )
    return send_sms("TOKEN_ISSUED", phone, student_name, msg, async_dispatch=True)


def send_token_called_sms(
    student_name: str,
    phone: str,
    token_id: str,
    counter_name: str,
    counter_label: str,
) -> Dict[str, Any]:
    msg = (
        f"QUENEXX ALERT: Token {token_id} is CALLED! "
        f"Please proceed immediately to {counter_name} ({counter_label})."
    )
    return send_sms("TOKEN_CALLED", phone, student_name, msg, async_dispatch=True)


def send_urgent_grace_recall_sms(
    student_name: str,
    phone: str,
    token_id: str,
    counter_name: str,
    remaining_seconds: int,
    recall_count: int,
) -> Dict[str, Any]:
    msg = (
        f"URGENT RECALL #{recall_count}: Only {max(0, remaining_seconds)}s grace time left for "
        f"QUENEXX Token {token_id}! Report to {counter_name} NOW."
    )
    return send_sms("URGENT_RECALL", phone, student_name, msg, async_dispatch=True)


def send_staff_approved_sms(
    staff_name: str,
    phone: str,
    assigned_counter: Optional[str],
) -> Dict[str, Any]:
    msg = f"QUENEXX: Congrats {staff_name}! Your Staff account is APPROVED for {assigned_counter or 'Counter Desk'}."
    return send_sms("STAFF_APPROVAL", phone, staff_name, msg, async_dispatch=True)


def send_admin_test_sms(target_phone: str) -> Dict[str, Any]:
    msg = "QUENEXX SMS Diagnostic Test: Live mobile SMS delivery is configured and operational."
    return send_sms("TEST_SMS", target_phone, "Administrator", msg, async_dispatch=False)
