"""Realistic payment traffic for the Kolapata Pay demo mesh.

The rate and the payments follow a real Bangladeshi payments day instead of a flat loop:
- time of day (Asia/Dhaka, UTC+6): quiet 01:00-06:00, morning commute, lunch, the 19:00-22:00 evening peak;
- day of week: Friday is lighter (weekend), Saturday slightly lighter;
- salary days (last 2 and first 3 days of the month) push volume up;
- short random bursts (a flash sale, a ferry departure) and per-second noise;
- each merchant has its own ticket size (metro fares are small, port payments large), log-normally spread;
- currencies are mostly BDT with a little USD/EUR/GBP.

Environment:
    KOLAPATA_BASE_RPS        average payments per second at a normal daytime hour (default 5)
    KOLAPATA_DAY_MINUTES     compress a full day into N real minutes for demos (default 0 = real clock)
    KOLAPATA_TRAFFIC_MODEL   "realistic" (default) or "flat" (the old fixed rate)
"""

from __future__ import annotations

import math
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Tuple

DHAKA = timezone(timedelta(hours=6))

# Relative traffic by hour of day in Dhaka (1.0 = a normal daytime hour).
HOURLY = [
    0.35, 0.22, 0.15, 0.12, 0.12, 0.18,  # 00-05: night
    0.35, 0.65, 0.95, 1.05, 1.00, 1.05,  # 06-11: commute, office
    1.25, 1.20, 1.00, 0.95, 1.00, 1.10,  # 12-17: lunch, afternoon
    1.30, 1.55, 1.70, 1.60, 1.15, 0.65,  # 18-23: evening peak
]
WEEKDAY = {4: 0.75, 5: 0.9}  # Python weekday(): Friday=4, Saturday=5


@dataclass(frozen=True)
class Merchant:
    name: str
    weight: float
    median_bdt: float
    spread: float  # log-normal sigma


MERCHANTS: List[Merchant] = [
    Merchant("dhaka-metro-rail", 0.45, 60.0, 0.45),
    Merchant("sylhet-tea-mart", 0.35, 480.0, 0.8),
    Merchant("chattogram-port-pay", 0.20, 9500.0, 1.0),
]
SENDERS: List[Tuple[str, float]] = [
    ("rahim.udd@kolapata.pay", 0.45),
    ("farhana.k@kolapata.pay", 0.35),
    ("tanvir.h@kolapata.pay", 0.20),
]
CURRENCIES: List[Tuple[str, float, float]] = [  # code, weight, BDT per unit
    ("BDT", 0.92, 1.0),
    ("USD", 0.05, 119.50),
    ("EUR", 0.02, 129.80),
    ("GBP", 0.01, 151.40),
]


def _pick(options: List[Tuple[str, float]]) -> str:
    r = random.random() * sum(w for _, w in options)
    for name, w in options:
        r -= w
        if r <= 0:
            return name
    return options[-1][0]


class TrafficModel:
    def __init__(self) -> None:
        self.mode = os.environ.get("KOLAPATA_TRAFFIC_MODEL", "realistic").lower()
        self.day_minutes = float(os.environ.get("KOLAPATA_DAY_MINUTES", "0") or 0)
        self._t0 = time.time()
        self._burst_until = 0.0
        self._burst_factor = 1.0

    def now(self) -> datetime:
        if self.day_minutes > 0:  # compressed demo day: 24 h every `day_minutes` real minutes
            elapsed = (time.time() - self._t0) * (24 * 60 / self.day_minutes)
            start = datetime.now(DHAKA).replace(hour=0, minute=0, second=0, microsecond=0)
            return start + timedelta(seconds=elapsed % 86400)
        return datetime.now(DHAKA)

    def multiplier(self) -> float:
        if self.mode == "flat":
            return 1.0
        t = self.now()
        h = t.hour + t.minute / 60.0
        lo, hi = HOURLY[int(h) % 24], HOURLY[(int(h) + 1) % 24]
        hourly = lo + (hi - lo) * (h - int(h))  # smooth between hours
        day = WEEKDAY.get(t.weekday(), 1.0)
        salary = 1.35 if t.day >= 28 or t.day <= 3 else 1.0
        now = time.time()
        if now > self._burst_until and random.random() < 0.004:  # ~1 burst every few minutes
            self._burst_until = now + random.uniform(20, 90)
            self._burst_factor = random.uniform(1.6, 2.6)
        burst = self._burst_factor if now < self._burst_until else 1.0
        noise = 1.0 + 0.15 * math.sin(now / 7.0) + random.uniform(-0.1, 0.1)
        return max(0.1, hourly * day * salary * burst * noise)

    def rate(self, base_rps: float) -> float:
        # Never fully idle: a minimum keeps the mesh observable at night.
        return max(1.0, min(24.0, base_rps * self.multiplier()))

    def payment(self) -> Tuple[str, str, float, str]:
        """Return (sender, merchant, amount, currency) for one realistic payment."""
        merchant = random.choices(MERCHANTS, weights=[m.weight for m in MERCHANTS])[0]
        currency, _, per_unit = random.choices(CURRENCIES, weights=[c[1] for c in CURRENCIES])[0]
        amount_bdt = random.lognormvariate(math.log(merchant.median_bdt), merchant.spread)
        amount = amount_bdt / per_unit
        amount = round(max(10.0 if currency == "BDT" else 0.5, amount), 2)
        return _pick(SENDERS), merchant.name, amount, currency

    def describe(self) -> dict:
        t = self.now()
        return {
            "mode": self.mode,
            "dhaka_time": t.strftime("%a %H:%M"),
            "compressed_day_minutes": self.day_minutes or None,
            "multiplier": round(self.multiplier(), 2),
        }
