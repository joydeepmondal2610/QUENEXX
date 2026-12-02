import os
import json
import sqlite3
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path
import bcrypt

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"


def _resolve_db_path() -> Path:
    if os.getenv("QUENEXX_DB_PATH"):
        target = Path(os.getenv("QUENEXX_DB_PATH"))
        target.parent.mkdir(parents=True, exist_ok=True)
        return target
    if os.getenv("VERCEL") or os.getenv("NOW_REGION"):
        tmp_dir = Path(tempfile.gettempdir()) / "quenexx_data"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        return tmp_dir / "quenexx.db"
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        probe = DATA_DIR / ".write_probe"
        probe.touch(exist_ok=True)
        probe.unlink(missing_ok=True)
        return DATA_DIR / "quenexx.db"
    except OSError:
        tmp_dir = Path(tempfile.gettempdir()) / "quenexx_data"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        return tmp_dir / "quenexx.db"


DB_PATH = _resolve_db_path()


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode = WAL;")
    except Exception:
        pass
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_schema() -> None:
    conn = get_connection()
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT UNIQUE NOT NULL,
                phone TEXT,
                rollNumber TEXT,
                password TEXT NOT NULL,
                role TEXT NOT NULL CHECK(role IN ('student', 'staff', 'admin')),
                department TEXT,
                requestedCounter TEXT,
                assignedCounter TEXT,
                status TEXT NOT NULL CHECK(status IN ('active', 'pending_otp', 'pending_approval', 'rejected', 'suspended')),
                isEmailVerified INTEGER DEFAULT 0,
                isPhoneVerified INTEGER DEFAULT 0,
                verificationToken TEXT,
                createdAt TEXT NOT NULL,
                updatedAt TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS otp_verifications (
                id TEXT PRIMARY KEY,
                userId TEXT NOT NULL,
                email TEXT NOT NULL,
                phone TEXT NOT NULL,
                purpose TEXT NOT NULL DEFAULT 'registration',
                targetRole TEXT NOT NULL DEFAULT 'student',
                otpCode TEXT NOT NULL,
                attempts INTEGER DEFAULT 0,
                maxAttempts INTEGER DEFAULT 5,
                expiresAt TEXT NOT NULL,
                createdAt TEXT NOT NULL,
                verifiedAt TEXT
            );

            CREATE TABLE IF NOT EXISTS sms_logs (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                recipientPhone TEXT NOT NULL,
                recipientName TEXT,
                message TEXT NOT NULL,
                provider TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('SENT', 'FAILED', 'SIMULATED_NO_CREDENTIALS')),
                error TEXT,
                timestamp TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS tokens (
                id TEXT PRIMARY KEY,
                studentName TEXT NOT NULL,
                studentEmail TEXT,
                rollNumber TEXT,
                phone TEXT,
                serviceId TEXT NOT NULL,
                counterId TEXT,
                isPriority INTEGER DEFAULT 0,
                priorityReason TEXT,
                status TEXT NOT NULL CHECK(status IN ('waiting', 'called', 'serving', 'completed', 'skipped', 'cancelled')),
                calledCount INTEGER DEFAULT 0,
                createdAt TEXT NOT NULL,
                calledAt TEXT,
                completedAt TEXT,
                estimatedWaitMinutes INTEGER DEFAULT 5,
                graceSeconds INTEGER DEFAULT 120,
                graceExpiresAt TEXT,
                isGraceCritical INTEGER DEFAULT 0,
                lastUrgentRecallAt TEXT
            );

            CREATE TABLE IF NOT EXISTS counters (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                label TEXT,
                staffId TEXT,
                staffName TEXT,
                serviceIds TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active', 'on_break', 'paused', 'closed')),
                currentTokenId TEXT,
                totalServedToday INTEGER DEFAULT 0,
                graceTimeSeconds INTEGER DEFAULT 120
            );

            CREATE TABLE IF NOT EXISTS email_logs (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                recipientEmail TEXT NOT NULL,
                recipientName TEXT,
                subject TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('SENT', 'FAILED', 'SIMULATED_NO_CREDENTIALS')),
                error TEXT,
                timestamp TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS audit_logs (
                id TEXT PRIMARY KEY,
                timestamp TEXT NOT NULL,
                action TEXT NOT NULL,
                category TEXT NOT NULL,
                actorEmail TEXT,
                actorName TEXT,
                actorRole TEXT,
                details TEXT NOT NULL,
                ip TEXT
            );

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )

        # Safe column & CHECK constraint migration for users (pending_otp + isPhoneVerified)
        user_sql_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='users'"
        ).fetchone()
        user_sql = (user_sql_row["sql"] or "") if user_sql_row else ""
        user_cols = {row["name"] for row in conn.execute("PRAGMA table_info(users)").fetchall()}
        if "rollNumber" not in user_cols:
            conn.execute("ALTER TABLE users ADD COLUMN rollNumber TEXT")
        if "isPhoneVerified" not in user_cols:
            conn.execute("ALTER TABLE users ADD COLUMN isPhoneVerified INTEGER DEFAULT 0")
        if "pending_otp" not in user_sql:
            conn.executescript(
                """
                CREATE TABLE users_migrated (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    email TEXT UNIQUE NOT NULL,
                    phone TEXT,
                    rollNumber TEXT,
                    password TEXT NOT NULL,
                    role TEXT NOT NULL CHECK(role IN ('student', 'staff', 'admin')),
                    department TEXT,
                    requestedCounter TEXT,
                    assignedCounter TEXT,
                    status TEXT NOT NULL CHECK(status IN ('active', 'pending_otp', 'pending_approval', 'rejected', 'suspended')),
                    isEmailVerified INTEGER DEFAULT 0,
                    isPhoneVerified INTEGER DEFAULT 0,
                    verificationToken TEXT,
                    createdAt TEXT NOT NULL,
                    updatedAt TEXT NOT NULL
                );
                INSERT INTO users_migrated (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                SELECT id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, COALESCE(isEmailVerified, 0), verificationToken, createdAt, updatedAt FROM users;
                DROP TABLE users;
                ALTER TABLE users_migrated RENAME TO users;
                """
            )

        # Safe column migration for tokens
        token_cols = {row["name"] for row in conn.execute("PRAGMA table_info(tokens)").fetchall()}
        if "rollNumber" not in token_cols:
            conn.execute("ALTER TABLE tokens ADD COLUMN rollNumber TEXT")
        if "graceSeconds" not in token_cols:
            conn.execute("ALTER TABLE tokens ADD COLUMN graceSeconds INTEGER DEFAULT 120")
        if "graceExpiresAt" not in token_cols:
            conn.execute("ALTER TABLE tokens ADD COLUMN graceExpiresAt TEXT")
        if "isGraceCritical" not in token_cols:
            conn.execute("ALTER TABLE tokens ADD COLUMN isGraceCritical INTEGER DEFAULT 0")
        if "lastUrgentRecallAt" not in token_cols:
            conn.execute("ALTER TABLE tokens ADD COLUMN lastUrgentRecallAt TEXT")

        # Migrate counters table if CHECK constraint lacks 'on_break' or column lacks graceTimeSeconds
        counter_sql_row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='counters'"
        ).fetchone()
        counter_sql = (counter_sql_row["sql"] or "") if counter_sql_row else ""
        counter_cols = {row["name"] for row in conn.execute("PRAGMA table_info(counters)").fetchall()}

        if "on_break" not in counter_sql or "graceTimeSeconds" not in counter_cols:
            conn.executescript(
                """
                CREATE TABLE counters_migrated (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    label TEXT,
                    staffId TEXT,
                    staffName TEXT,
                    serviceIds TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active', 'on_break', 'paused', 'closed')),
                    currentTokenId TEXT,
                    totalServedToday INTEGER DEFAULT 0,
                    graceTimeSeconds INTEGER DEFAULT 120
                );
                INSERT INTO counters_migrated (id, name, label, staffId, staffName, serviceIds, status, currentTokenId, totalServedToday, graceTimeSeconds)
                SELECT id, name, label, staffId, staffName, serviceIds, status, currentTokenId, totalServedToday, 120 FROM counters;
                DROP TABLE counters;
                ALTER TABLE counters_migrated RENAME TO counters;
                """
            )

        conn.commit()
    finally:
        conn.close()


def _iso_now(offset_minutes: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(minutes=offset_minutes)
    return dt.isoformat().replace("+00:00", "Z")


def hash_password(plain_password: str) -> str:
    salt = bcrypt.gensalt(rounds=10)
    return bcrypt.hashpw(plain_password.encode("utf-8"), salt).decode("utf-8")


def verify_password(plain_password: str, hashed_password: str) -> bool:
    try:
        return bcrypt.checkpw(plain_password.encode("utf-8"), hashed_password.encode("utf-8"))
    except Exception:
        return False


def bootstrap_database() -> None:
    init_schema()
    conn = get_connection()
    try:
        admin_email = (os.getenv("ADMIN_EMAIL") or "admin@ju.com").lower().strip()
        admin_password = os.getenv("ADMIN_PASSWORD") or "admin12345"
        admin_name = os.getenv("ADMIN_NAME") or "Campus Chief Administrator"
        admin_dept = os.getenv("ADMIN_DEPARTMENT") or "Central Campus Administration"

        # 1. Seed Bootstrap Admin securely with bcrypt
        existing_admin = conn.execute("SELECT id FROM users WHERE email = ?", (admin_email,)).fetchone()
        if not existing_admin:
            now = _iso_now()
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "USR-ADMIN-01",
                    admin_name,
                    admin_email,
                    "+91-9832011001",
                    None,
                    hash_password(admin_password),
                    "admin",
                    admin_dept,
                    "All Counters",
                    "ALL",
                    "active",
                    1,
                    1,
                    None,
                    now,
                    now,
                ),
            )
            print(f"[QUENEXX DB] Bootstrap Administrator created securely ({admin_email}).")

        # 2. Seed Demo Staff (Approved & Active)
        staff_email = "staff@campus.edu"
        if not conn.execute("SELECT id FROM users WHERE email = ?", (staff_email,)).fetchone():
            now = _iso_now()
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "USR-STAFF-01",
                    "Dr. P. Sen (Admission Officer)",
                    staff_email,
                    "+91-9832045002",
                    None,
                    hash_password("staff12345"),
                    "staff",
                    "Academic Section",
                    "C1",
                    "C1",
                    "active",
                    1,
                    1,
                    None,
                    now,
                    now,
                ),
            )

        # 3. Seed Demo Pending Staff (Approval Workflow)
        pending_staff_email = "subrata.staff@campus.edu"
        if not conn.execute("SELECT id FROM users WHERE email = ?", (pending_staff_email,)).fetchone():
            now = _iso_now()
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "USR-STAFF-PENDING-01",
                    "Prof. Subrata Das",
                    pending_staff_email,
                    "+91-9434055219",
                    None,
                    hash_password("staff12345"),
                    "staff",
                    "Finance & Accounts Section",
                    "C3",
                    None,
                    "pending_approval",
                    1,
                    1,
                    None,
                    now,
                    now,
                ),
            )

        # 4. Seed Demo Student (with Roll Number)
        student_email = "student@campus.edu"
        if not conn.execute("SELECT id FROM users WHERE email = ?", (student_email,)).fetchone():
            now = _iso_now()
            conn.execute(
                """
                INSERT INTO users (id, name, email, phone, rollNumber, password, role, department, requestedCounter, assignedCounter, status, isEmailVerified, isPhoneVerified, verificationToken, createdAt, updatedAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "USR-STUDENT-01",
                    "Joydeep Roy",
                    student_email,
                    "+91-9876543210",
                    "2023CSE042",
                    hash_password("student12345"),
                    "student",
                    "Computer Science & Engineering",
                    None,
                    None,
                    "active",
                    1,
                    1,
                    None,
                    now,
                    now,
                ),
            )

        # 5. Seed Default Counters (each with admin-configurable graceTimeSeconds)
        counter_count = conn.execute("SELECT count(*) as count FROM counters").fetchone()["count"]
        if counter_count == 0:
            counters = [
                ("C1", "Counter 1", "Academic & Admissions", "USR-STAFF-01", "Dr. P. Sen (Admission Officer)", json.dumps(["ADM", "ACC"]), "active", "A-039", 38, 120),
                ("C2", "Counter 2", "Medical & Health Clinic", None, "Dr. P. Roy (MO)", json.dumps(["MED"]), "active", "M-018", 24, 120),
                ("C3", "Counter 3", "Library & Student Services", None, "Mr. A. Sengupta", json.dumps(["LIB", "CAN"]), "active", "L-045", 52, 90),
                ("C4", "Counter 4", "Priority Lane & IT Desk", None, "Ms. T. Banerjee", json.dumps(["IT", "ADM", "MED", "ACC", "LIB", "CAN"]), "active", "A-040", 31, 150),
            ]
            conn.executemany(
                """
                INSERT INTO counters (id, name, label, staffId, staffName, serviceIds, status, currentTokenId, totalServedToday, graceTimeSeconds)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                counters,
            )

        # 6. Seed Demo Tokens
        token_count = conn.execute("SELECT count(*) as count FROM tokens").fetchone()["count"]
        if token_count == 0:
            demo_tokens = [
                ("A-039", "Rohan Sharma", "rohan.demo@campus.edu", "2023CSE011", "+91-98****1021", "ADM", "C1", 0, None, "serving", 1, _iso_now(-15), _iso_now(-4), None, 0, 120, None, 0, None),
                ("M-018", "Debarati Ghosh", "debarati.demo@campus.edu", "2023ECE024", "+91-98****4492", "MED", "C2", 0, None, "serving", 1, _iso_now(-12), _iso_now(-2), None, 0, 120, None, 0, None),
                ("L-045", "Subhajit Pal", "subhajit.demo@campus.edu", "2023ME018", "+91-98****8811", "LIB", "C3", 0, None, "serving", 1, _iso_now(-10), _iso_now(-1), None, 0, 90, None, 0, None),
                ("A-040", "B. Sen (Faculty / Senior)", "bsen.demo@campus.edu", "FAC-004", "+91-98****0034", "ADM", "C4", 1, "Senior Faculty Clearance", "serving", 1, _iso_now(-8), _iso_now(-1), None, 0, 150, None, 0, None),
                ("A-041", "Rahul Roy", "rahul.demo@campus.edu", "2023CSE031", "+91-98****3319", "ADM", None, 0, None, "waiting", 0, _iso_now(-6), None, None, 3, 120, None, 0, None),
                ("A-042", "Joydeep Roy", student_email, "2023CSE042", "+91-98****5520", "ADM", None, 0, None, "waiting", 0, _iso_now(-4), None, None, 6, 120, None, 0, None),
                ("M-019", "Ananya Das", "ananya.demo@campus.edu", "2024ECE108", "+91-98****9012", "MED", None, 0, None, "waiting", 0, _iso_now(-3), None, None, 4, 120, None, 0, None),
                ("F-012", "Priya Mukherjee", "priya.demo@campus.edu", "2023EE019", "+91-98****6110", "ACC", None, 0, None, "waiting", 0, _iso_now(-2), None, None, 5, 120, None, 0, None),
            ]
            conn.executemany(
                """
                INSERT INTO tokens (id, studentName, studentEmail, rollNumber, phone, serviceId, counterId, isPriority, priorityReason, status, calledCount, createdAt, calledAt, completedAt, estimatedWaitMinutes, graceSeconds, graceExpiresAt, isGraceCritical, lastUrgentRecallAt)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                demo_tokens,
            )

        # 7. Seed Initial Audit Logs
        audit_count = conn.execute("SELECT count(*) as count FROM audit_logs").fetchone()["count"]
        if audit_count == 0:
            initial_logs = [
                ("LOG-001", _iso_now(-60), "SYSTEM_BOOT", "System", admin_email, admin_name, "admin", "QUENEXX Smart Queue Engine initialized with Python FastAPI, Erlang-C Queueing Model, and SQLite WAL persistence.", "127.0.0.1"),
                ("LOG-002", _iso_now(-50), "STAFF_REGISTERED", "Staff Registration", pending_staff_email, "Prof. Subrata Das", "staff", "Staff application submitted for Finance & Accounts Section. Status: PENDING_APPROVAL.", "192.168.1.45"),
                ("LOG-003", _iso_now(-30), "TOKEN_ISSUED", "Queue Lifecycle", student_email, "Joydeep Roy", "student", "Issued Virtual Token A-042 for Admission Office (Roll: 2023CSE042, Position 3rd, Erlang-C Wait ≈ 6 min).", "192.168.1.104"),
            ]
            conn.executemany(
                """
                INSERT INTO audit_logs (id, timestamp, action, category, actorEmail, actorName, actorRole, details, ip)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                initial_logs,
            )

        conn.commit()
    finally:
        conn.close()
