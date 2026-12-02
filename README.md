# QUENEXX – Smart Queue Management System (100% Python)

---

## 🌟 Executive Summary
**QUENEXX** is a 100% Python full-stack Smart Queue Management Web Application powered by **FastAPI**, **Jinja2**, **SQLite (WAL mode)**, **`smtplib`**, and the **Erlang-C ($M/M/c$) queueing theory engine**. It enforces **Roll Number verification** on student registration and a strict **2 tokens per student per counter per day** limit to prevent queue spamming and phishing.

---

## 📐 Mathematical Waiting-Time Model: Erlang-C ($M/M/c$)

Implemented in [`server/erlang_c.py`](server/erlang_c.py):

$$W_q = \frac{P_{wait}}{c\mu - \lambda}$$

$$P_{wait} = \frac{\frac{(\lambda/\mu)^c}{c!(1-\rho)}}{\sum_{n=0}^{c-1} \frac{(\lambda/\mu)^n}{n!} + \frac{(\lambda/\mu)^c}{c!(1-\rho)}}$$

$$\rho = \frac{\lambda}{c\mu} < 1 \quad \text{(Equilibrium Stability Condition)}$$

---

## 🛡️ Anti-Spam & Security Rules
- **Roll Number Required:** Every student registration requires a unique **Roll Number** alongside Full Name, Email, and Password.
- **2 Tokens / Counter / Day Limit:** Registered students can generate at most **2 tokens per day per counter/service** (bound to their verified session email & Roll Number) to prevent spamming and phishing.

---

## 📧 Real SMTP Email Dispatch Engine

Implemented in [`server/email_service.py`](server/email_service.py) using Python's `smtplib` and `email.mime`:

1. **Email 1: User Registration** — Welcome email with portal access and Roll Number confirmation.
2. **Email 2: Token Generation** — Virtual token card with queue position and Erlang-C ETA.
3. **Email 3: Token Being Called** — Dispatched immediately when staff clicks **"Call Next Token"**.
4. **Email 3B: Turn Approaching Alert** — Sent when only 2 tokens remain ahead.
5. **Email 4 & 4B: Staff Registration** — Application-received confirmation to staff and alert to Admin.
6. **Email 5: Staff Approved** — Approval notification with assigned counter desk.
7. **Email 6: Staff Rejected** — Administrative decision notice.
8. **Email 7: Token Cancellation** — Confirmation when a student cancels a token.

---

## 🚀 Quick Start (Python)

1. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Run the application:
   ```bash
   python app.py
   ```
   *(Or double-click `run_tokenflow.bat` on Windows.)*
3. Open in your browser:
   ```
   http://127.0.0.1:5000
   ```

---

## 🔐 Default Demo Accounts
- **Administrator:** `admin@ju.com` / `admin12345` (configurable via `.env`)
- **Counter Staff:** `staff@campus.edu` / `staff12345`
- **Student:** `student@campus.edu` / `student12345` (Roll: `2023CSE042`)
