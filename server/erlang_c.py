"""
Erlang-C Queueing Model Engine for QUENEXX - Smart Queue Management System
Based on M/M/c multi-server queueing theory:

Formulas:
1. Counter Utilization:
   rho = lambda / (c * mu)

2. Probability of Delay (Erlang-C Formula):
   P_wait = [ ((lambda/mu)^c / (c! * (1 - rho))) ] / [ sum_{n=0}^{c-1} ((lambda/mu)^n / n!) + ((lambda/mu)^c / (c! * (1 - rho))) ]

3. Expected Waiting Time Before Service:
   W_q = P_wait / (c * mu - lambda)
"""

import math
from typing import Optional, Dict, Any


def factorial(n: int) -> int:
    if n < 0:
        return 1
    return math.factorial(n)


def calculate_erlang_c(lambda_rate: float, mu: float, c: int) -> Dict[str, Any]:
    """Calculate Erlang-C queueing metrics."""
    active_counters = max(1, int(c or 1))
    service_rate = max(0.001, float(mu or 0.2))
    arrival_rate = max(0.001, float(lambda_rate or 0.15))

    A = arrival_rate / service_rate  # Offered traffic in Erlangs
    rho = arrival_rate / (active_counters * service_rate)  # Utilization

    is_stable = rho < 1.0
    safe_rho = min(0.98, max(0.01, rho))

    # Denominator Part 1: sum_{n=0}^{c-1} (A^n / n!)
    sum_part = sum((A ** n) / factorial(n) for n in range(active_counters))

    # Denominator Part 2 & Numerator: (A^c / (c! * (1 - safe_rho)))
    c_factorial = factorial(active_counters)
    top_term = (A ** active_counters) / (c_factorial * (1.0 - safe_rho))

    # Probability of having to wait (P_wait)
    P_wait = min(1.0, max(0.0, top_term / (sum_part + top_term)))

    # Expected waiting time in queue (W_q) in minutes
    effective_arrival = arrival_rate if is_stable else (active_counters * service_rate * 0.98)
    denom_wq = max(0.001, (active_counters * service_rate) - effective_arrival)
    W_q = P_wait / denom_wq

    return {
        "lambda": arrival_rate,
        "mu": service_rate,
        "c": active_counters,
        "A": round(A, 4),
        "rho": round(rho, 4),
        "rhoPercent": int(rho * 100 + 0.5),
        "isStable": is_stable,
        "P_wait": round(P_wait, 4),
        "P_waitPercent": int(P_wait * 100 + 0.5),
        "W_q": round(W_q, 2),
        "avgServiceTimeMinutes": round(1.0 / service_rate, 1),
    }


def calculate_token_wait_erlang_c(
    position: int,
    avg_service_time_minutes: float = 5.0,
    active_counters_count: int = 1,
    recent_arrival_rate: Optional[float] = None,
) -> Dict[str, Any]:
    """Calculate token-specific waiting time combining Erlang-C delay and queue position."""
    c = max(1, int(active_counters_count or 1))
    avg_service_time = max(1.0, float(avg_service_time_minutes or 5.0))
    mu = 1.0 / avg_service_time

    lambda_rate = (
        float(recent_arrival_rate)
        if recent_arrival_rate is not None and recent_arrival_rate > 0
        else (c * mu) * 0.72
    )

    erlang = calculate_erlang_c(lambda_rate=lambda_rate, mu=mu, c=c)

    if position <= 0:
        return {
            "minutes": 0,
            "formattedText": "Now Serving / Ready",
            "erlang": erlang,
        }

    queue_drain_minutes = (position - 1) * (avg_service_time / c)
    expected_wait_minutes = erlang["P_wait"] * erlang["W_q"] + queue_drain_minutes
    rounded_minutes = max(1, int(expected_wait_minutes + 0.5))

    return {
        "minutes": rounded_minutes,
        "formattedText": f"≈ {rounded_minutes} min",
        "position": position,
        "erlang": erlang,
        "breakdown": {
            "position": position,
            "peopleAhead": max(0, position - 1),
            "avgServiceTimeMinutes": avg_service_time,
            "activeCounters": c,
            "utilizationPercent": erlang["rhoPercent"],
            "probabilityWaitPercent": erlang["P_waitPercent"],
            "expectedQueueWait": erlang["W_q"],
            "formula": "W_q = P_wait / (c·μ - λ)",
            "erlangCFormula": "P_wait = [ (λ/μ)^c / (c!(1-ρ)) ] / [ Σ (λ/μ)^n/n! + (λ/μ)^c / (c!(1-ρ)) ]",
        },
    }
